import json
import os
from http import HTTPStatus
from typing import Optional, Union

from aws_lambda_powertools import Logger, Metrics, Tracer
from aws_lambda_powertools.event_handler import (
    APIGatewayRestResolver,
    CORSConfig,
    Response,
    content_types,
)
from aws_lambda_powertools.event_handler.exceptions import (
    BadRequestError,
    ForbiddenError,
    NotFoundError,
)
from aws_lambda_powertools.event_handler.openapi.exceptions import (
    RequestValidationError,
)
from aws_lambda_powertools.event_handler.openapi.params import Body, Path, Query
from aws_lambda_powertools.logging import correlation_paths
from aws_lambda_powertools.utilities.typing import LambdaContext
from boto3.dynamodb.conditions import And, Attr, Key
from dynamodb import (
    SegmentWriteConflict,
    TimeRangeBoundary,
    delete_flow_segments,
    get_key_and_args,
    get_timerange_expression,
    segments_table,
    validate_object_id,
    write_segment_and_claim,
)
from mediatimestamp.immutable import TimeRange
from neptune import (
    check_node_exists,
    enhance_resources,
    merge_delete_request,
    query_node,
    update_flow_segments_updated,
)
from pydantic import ValidationError
from schema import (
    Deletionrequest,
    Flowsegment,
    Flowsegmentbulkfailure,
    Flowsegmentpost,
    Timerange,
    Uuid,
)
from schema_extra import ValidatedFlowsegmentpost
from segment_get_urls import populate_get_urls
from typing_extensions import Annotated
from utils import (
    base_delete_request_dict,
    count_items_within_response_size,
    generate_failed_segment,
    generate_link_url,
    model_dump,
    parse_tag_parameters,
    parse_timerange,
    publish_event,
    put_message,
    raise_validation_error,
    reject_null_body_fields,
)

tracer = Tracer()
logger = Logger()
app = APIGatewayRestResolver(
    enable_validation=True, cors=CORSConfig(expose_headers=["*"])
)
app.use(middlewares=[reject_null_body_fields])
metrics = Metrics()
s3_queue = os.environ["S3_QUEUE_URL"]
del_queue = os.environ["DELETE_QUEUE_URL"]

UUID_PATTERN = Uuid.model_fields["root"].metadata[0].pattern
TIMERANGE_PATTERN = Timerange.model_fields["root"].metadata[0].pattern


@app.head("/flows/<flowId>/segments")
@app.get("/flows/<flowId>/segments")
@tracer.capture_method(capture_response=False)
def get_flow_segments_by_id(
    flow_id: Annotated[
        str, Path(alias="flowId")
    ],  # There is a special case here where 404 is defined for an invalid (bad format) flowId
    param_object_id: Annotated[Optional[str], Query(alias="object_id")] = None,
    param_timerange: Annotated[
        Optional[str], Query(alias="timerange", pattern=TIMERANGE_PATTERN)
    ] = None,
    param_reverse_order: Annotated[Optional[bool], Query(alias="reverse_order")] = None,
    param_verbose_storage: Annotated[
        Optional[bool], Query(alias="verbose_storage")
    ] = None,
    param_accept_get_urls: Annotated[
        Optional[str], Query(alias="accept_get_urls", pattern=r"^([^,]+(,[^,]+)*)?$")
    ] = None,
    param_accept_storage_ids: Annotated[
        Optional[str],
        Query(
            alias="accept_storage_ids",
            pattern=r"^([0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})(,[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})*$",
        ),
    ] = None,
    param_presigned: Annotated[Optional[bool], Query(alias="presigned")] = None,
    param_page: Annotated[Optional[str], Query(alias="page")] = None,
    param_limit: Annotated[Optional[int], Query(alias="limit", gt=0)] = None,
    param_include_object_timerange: Annotated[
        Optional[bool], Query(alias="include_object_timerange")
    ] = None,
):
    try:
        Uuid(root=flow_id)
    except ValidationError as ex:
        raise NotFoundError("The flow ID in the path is invalid.") from ex  # 404
    # Parsed before any early return so HEAD rejects malformed filters as GET does
    sb_tag_values, sb_tag_exists = parse_tag_parameters(
        app.current_event.query_string_parameters,
        value_prefixes=("storage_backend_tag",),
        exists_prefixes=("storage_backend_tag_exists",),
    )
    if not check_node_exists("flow", flow_id):
        return Response(
            status_code=HTTPStatus.OK.value,  # 200
            content_type=content_types.APPLICATION_JSON,
            body=json.dumps([]),
        )
    args = get_key_and_args(
        flow_id,
        {
            "reverse_order": param_reverse_order,
            "limit": param_limit,
            "page": param_page,
            "timerange": param_timerange,
            "object_id": param_object_id,
        },
    )
    reverse_order = not args["ScanIndexForward"]
    query = segments_table.query(**args)
    items = query["Items"]
    custom_headers = {}
    while "LastEvaluatedKey" in query and len(items) < args["Limit"]:
        args["ExclusiveStartKey"] = query["LastEvaluatedKey"]
        query = segments_table.query(**args)
        items.extend(query["Items"][: args["Limit"] - len(items)])
    custom_headers["X-Paging-Timerange"] = get_paging_timerange(items)
    if "LastEvaluatedKey" in query:
        next_key = (
            items[-1]["timerange_end"]
            if items
            else query["LastEvaluatedKey"]["timerange_end"]
        )
        custom_headers["X-Paging-NextKey"] = str(next_key)
        custom_headers["Link"] = generate_link_url(app.current_event, str(next_key))
    # Set Paging Limit header if paging limit being used is not the one specified
    if "LastEvaluatedKey" in query or param_limit != args["Limit"]:
        custom_headers["X-Paging-Limit"] = str(args["Limit"])
    custom_headers["X-Paging-Count"] = str(len(items))
    custom_headers["X-Paging-Reverse-Order"] = str(reverse_order)
    if app.current_event.request_context.http_method == "HEAD":
        return Response(
            status_code=HTTPStatus.OK.value,  # 200
            content_type=content_types.APPLICATION_JSON,
            body=None,
            headers=custom_headers,
        )
    # object_timerange is only stored when it differs from the segment
    # timerange. When requested, always return it (falling back to the
    # segment timerange when not stored); otherwise remove it.
    for item in items:
        if param_include_object_timerange:
            item.setdefault("object_timerange", item["timerange"])
        else:
            item.pop("object_timerange", None)
    populate_get_urls(
        items,
        param_accept_get_urls,
        param_verbose_storage,
        param_accept_storage_ids,
        param_presigned,
        storage_backend_tag_values=sb_tag_values,
        storage_backend_tag_exists=sb_tag_exists,
    )
    schema_items = [Flowsegment(**item) for item in items]
    body = model_dump(schema_items)
    # A page too large for a Lambda response would fail with 502, so end it
    # early and let the client continue from the last item returned. HEAD
    # describes the page as stored, as it returns before get_urls are built.
    kept = count_items_within_response_size(body)
    if kept < len(body):
        body = body[:kept]
        items = items[:kept]
        next_key = str(items[-1]["timerange_end"])
        custom_headers["X-Paging-Timerange"] = get_paging_timerange(items)
        custom_headers["X-Paging-NextKey"] = next_key
        custom_headers["Link"] = generate_link_url(app.current_event, next_key)
        # The limit actually used for this page, which the spec allows to be
        # lower than requested when the request was too high
        custom_headers["X-Paging-Limit"] = str(kept)
        custom_headers["X-Paging-Count"] = str(kept)
    return Response(
        status_code=HTTPStatus.OK.value,  # 200
        content_type=content_types.APPLICATION_JSON,
        body=body,
        headers=custom_headers,
    )


def get_paging_timerange(items: list) -> str:
    """Returns the timerange covered by a page of segments"""
    match len(items):
        case 0:
            return "()"
        case 1:
            return items[0]["timerange"]
        case _:
            return str(
                TimeRange.from_str(items[0]["timerange"]).extend_to_encompass_timerange(
                    TimeRange.from_str(items[-1]["timerange"])
                )
            )


@app.post("/flows/<flowId>/segments")
@tracer.capture_method(capture_response=False)
def post_flow_segments_by_id(
    flow_segment: Annotated[
        Union[ValidatedFlowsegmentpost, list[ValidatedFlowsegmentpost]], Body()
    ],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node("flow", flow_id)
    except ValueError as e:
        raise NotFoundError("The flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    if not item.get("container"):
        raise BadRequestError("Bad request. The flow 'container' is not set.")  # 400
    if isinstance(flow_segment, list):
        failed_segments = []
        for segment in flow_segment:
            segment_result = process_single_segment(item, segment)
            if segment_result:
                failed_segments.append(segment_result)
        if len(failed_segments) == 0:
            return None, HTTPStatus.CREATED.value  # 201
        else:
            return (
                model_dump(Flowsegmentbulkfailure(failed_segments=failed_segments)),
                HTTPStatus.OK.value,
            )  # 200
    # Single segment requests keep the original (pre-bulk) API behaviour.
    else:
        segment_result = process_single_segment(item, flow_segment)
        if segment_result:
            raise BadRequestError(segment_result.error.summary)  # 400
        else:
            return None, HTTPStatus.CREATED.value  # 201


@app.delete("/flows/<flowId>/segments")
@tracer.capture_method(capture_response=False)
def delete_flow_segments_by_id(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
    param_timerange: Annotated[
        Optional[str], Query(alias="timerange", pattern=TIMERANGE_PATTERN)
    ] = None,
    param_object_id: Annotated[Optional[str], Query(alias="object_id")] = None,
):
    try:
        item = query_node("flow", flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    # The spec defaults timerange to "_" (all time) when not supplied
    timerange_to_delete = (
        parse_timerange(param_timerange) if param_timerange else TimeRange.eternity()
    )
    deletion_request_dict = None
    if param_object_id:
        # Not able to handle return of Delete Request as delete requests do not support "object_id" query parameter
        delete_flow_segments(
            flow_id,
            {
                "timerange": param_timerange,
                "object_id": param_object_id,
            },
            timerange_to_delete,
            app.lambda_context,
            s3_queue,
            del_queue,
            None,
        )
        return None, HTTPStatus.NO_CONTENT.value  # 204
    deletion_request_dict = {
        **base_delete_request_dict(flow_id, app.current_event.request_context),
        "delete_flow": False,
        "timerange_to_delete": str(timerange_to_delete),
        "timerange_remaining": str(timerange_to_delete),
    }
    # Persist before enqueueing so the worker never receives a message for a
    # delete request that does not yet exist in Neptune.
    merge_delete_request(deletion_request_dict)
    put_message(del_queue, deletion_request_dict)
    if deletion_request_dict is not None:
        return Response(
            status_code=HTTPStatus.ACCEPTED.value,  # 202
            content_type=content_types.APPLICATION_JSON,
            body=model_dump(Deletionrequest(**deletion_request_dict)),
            headers={
                "Location": f"https://{app.current_event.request_context.domain_name}{app.current_event.request_context.path.split('/flows/')[0]}/flow-delete-requests/{deletion_request_dict['id']}"
            },
        )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@logger.inject_lambda_context(
    log_event=True, correlation_id_path=correlation_paths.API_GATEWAY_REST
)
@tracer.capture_lambda_handler(capture_response=False)
@metrics.log_metrics(capture_cold_start_metric=True)
def lambda_handler(event: dict, context: LambdaContext) -> dict:
    return app.resolve(event, context)


@app.exception_handler(RequestValidationError)
def handle_validation_error(ex: RequestValidationError):
    raise_validation_error(ex, app.current_event.http_method)


@tracer.capture_method(capture_response=False)
def check_overlapping_segments(flow_id, segment_timerange):
    args = {
        "KeyConditionExpression": And(
            Key("flow_id").eq(flow_id),
            get_timerange_expression(Key, TimeRangeBoundary.END, segment_timerange),
        ),
        "FilterExpression": get_timerange_expression(
            Attr, TimeRangeBoundary.START, segment_timerange
        ),
    }
    query = segments_table.query(**args)
    items = query["Items"]
    while "LastEvaluatedKey" in query:
        args["ExclusiveStartKey"] = query["LastEvaluatedKey"]
        query = segments_table.query(**args)
        items.extend(query["Items"])
    return len(items) > 0


@tracer.capture_method(capture_response=False)
def process_single_segment(flow: dict, flow_segment: Flowsegmentpost) -> None:
    """Process a single flow segment POST request"""
    item_dict = model_dump(flow_segment)
    segment_timerange = parse_timerange(item_dict["timerange"])
    if segment_timerange.is_empty():
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The timerange of the segment MUST NOT be empty.",
        )
    if segment_timerange.start is None or segment_timerange.end is None:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The timerange of the segment MUST have a finite start and end.",
        )
    if not segment_timerange.includes_start():
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The timerange start of the segment MUST be inclusive.",
        )
    validation = validate_object_id(flow_segment, flow["id"])
    if not validation["valid"]:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            validation["message"],
        )
    # Enforce consistency between the Flow's init_segments flag and whether
    # the Segment resolves to an init Object (init_object_id may be recovered
    # by validate_object_id on Media Object re-use).
    flow_init_segments = bool(flow.get("essence_parameters", {}).get("init_segments"))
    segment_has_init = bool(validation.get("init_object_id"))
    if segment_has_init and not flow_init_segments:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. init_object_id may only be set when the Flow's `init_segments` is true.",
        )
    if flow_init_segments and not segment_has_init:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. This Flow uses initialisation segments so every Flow Segment MUST reference an init_object_id.",
        )
    if check_overlapping_segments(flow["id"], segment_timerange):
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The timerange of the segment MUST NOT overlap any other segment in the same Flow.",
        )
    item_dict["timerange_start"] = segment_timerange.start.to_nanosec() + (
        0 if segment_timerange.includes_start() else 1
    )
    item_dict["timerange_end"] = segment_timerange.end.to_nanosec() - (
        0 if segment_timerange.includes_end() else 1
    )
    if validation["storage_id"]:
        item_dict["storage_ids"] = [validation["storage_id"]]
    if validation.get("init_object_id"):
        item_dict["init_object_id"] = validation["init_object_id"]
    if validation["init_storage_id"]:
        item_dict["init_storage_ids"] = [validation["init_storage_id"]]
    if (
        validation["object_timerange"]
        and validation["object_timerange"] != item_dict["timerange"]
    ):
        item_dict["object_timerange"] = validation["object_timerange"]
    # All validation has passed, so write the segment and claim the Object(s)
    # together. A concurrent registration may have passed the same checks, so
    # the write refuses to replace an existing segment row.
    conflict = write_segment_and_claim(
        {**item_dict, "flow_id": flow["id"]}, validation.get("claim")
    )
    if conflict == SegmentWriteConflict.SEGMENT:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The timerange of the segment MUST NOT overlap any other segment in the same Flow.",
        )
    if conflict == SegmentWriteConflict.OBJECT:
        return generate_failed_segment(
            flow_segment.object_id,
            item_dict["timerange"],
            "Bad request. The Object is being deleted, or was changed by another request while this segment was being registered.",
        )
    # Route flows/segments_added the same way as the flows/updated event just
    # published, reusing its resources instead of resolving them again.
    resources = update_flow_segments_updated(flow["id"])
    if resources is None:
        # The Flow was deleted part-way through the request
        resources = enhance_resources(
            [
                f"tams:flow:{flow['id']}",
                f"tams:source:{flow['source_id']}",
                *set(
                    f"tams:flow-collected-by:{c_id}"
                    for c_id in flow.get("collected_by", [])
                ),
            ]
        )
    publish_event(
        "flows/segments_added",
        {"flow_id": flow["id"], "segments": [item_dict]},
        list(resources),
    )
