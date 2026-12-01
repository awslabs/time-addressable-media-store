# pylint: disable=too-many-lines
import json
import os
import uuid
from datetime import datetime, timedelta
from http import HTTPStatus
from typing import Optional

# pylint: disable=no-member
import constants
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
from dynamodb import (
    get_default_storage_backend,
    get_flow_timerange,
    get_overlapping_timerange,
    get_storage_backend,
    storage_table,
)
from mediatimestamp.immutable import TimeRange
from neptune import (
    check_delete_source,
    check_node_exists,
    delete_flow,
    enhance_resources,
    merge_delete_request,
    merge_source_flow,
    query_flow_collection,
    query_flows,
    query_node,
    query_node_property,
    query_node_tags,
    set_flow_collection,
    set_node_property,
    validate_flow_collection,
)
from pydantic import StrictBool, StrictInt
from schema import (
    Contentformat,
    Deletionrequest,
    Flowcollection,
    FlowcollectionItem,
    Flowget,
    Flowput,
    Flowput3,
    Flowstatus,
    Flowstorage,
    Flowstoragepost,
    Httprequest,
    MediaObject,
    Mimetype,
    Tags,
    Timerange,
    Uuid,
    Uuidlistempty,
)
from schema_extra import FlowsSortBy
from typing_extensions import Annotated
from utils import (
    DecodedPathStr,
    base_delete_request_dict,
    direct_s3_url,
    generate_link_url,
    generate_presigned_url,
    get_username,
    model_dump,
    new_metadata_version,
    opencypher_property_name,
    parse_tag_parameters,
    parse_timerange,
    publish_event,
    put_message,
    raise_validation_error,
    reject_null_body_fields,
    validate_frame_rate,
    validate_raw_essence_parameters,
)

tracer = Tracer()
logger = Logger()
app = APIGatewayRestResolver(
    enable_validation=True, cors=CORSConfig(expose_headers=["*"])
)
app.use(middlewares=[reject_null_body_fields])
metrics = Metrics()

record_type = "flow"
del_queue = os.environ["DELETE_QUEUE_URL"]

UUID_PATTERN = Uuid.model_fields["root"].metadata[0].pattern
TIMERANGE_PATTERN = Timerange.model_fields["root"].metadata[0].pattern
MIMETYPE_PATTERN = Mimetype.model_fields["root"].metadata[0].pattern
UUIDLISTEMPTY_PATTERN = Uuidlistempty.model_fields["root"].metadata[0].pattern


@app.head("/flows")
@app.get("/flows")
@tracer.capture_method(capture_response=False)
def get_flows(
    param_source_id: Annotated[
        Optional[str], Query(alias="source_id", pattern=UUID_PATTERN)
    ] = None,
    param_timerange: Annotated[
        Optional[str], Query(alias="timerange", pattern=TIMERANGE_PATTERN)
    ] = None,
    param_format: Annotated[Optional[Contentformat], Query(alias="format")] = None,
    param_codec: Annotated[
        Optional[str], Query(alias="codec", pattern=MIMETYPE_PATTERN)
    ] = None,
    param_profile_id: Annotated[
        Optional[str], Query(alias="profile_id", pattern=UUID_PATTERN)
    ] = None,
    param_label: Annotated[Optional[str], Query(alias="label")] = None,
    param_frame_width: Annotated[Optional[int], Query(alias="frame_width")] = None,
    param_frame_height: Annotated[Optional[int], Query(alias="frame_height")] = None,
    param_init_segments: Annotated[Optional[bool], Query(alias="init_segments")] = None,
    param_reverse_order: Annotated[Optional[bool], Query(alias="reverse_order")] = None,
    param_sort_by: Annotated[Optional[FlowsSortBy], Query(alias="sort_by")] = None,
    param_status: Annotated[Optional[Flowstatus], Query(alias="status")] = None,
    param_collected_by_ids: Annotated[
        Optional[str],
        Query(alias="collected_by_ids", pattern=UUIDLISTEMPTY_PATTERN),
    ] = None,
    param_page: Annotated[Optional[str], Query(alias="page")] = None,
    param_limit: Annotated[Optional[int], Query(alias="limit", gt=0)] = None,
):
    param_tag_values, param_tag_exists = parse_tag_parameters(
        app.current_event.query_string_parameters
    )
    reverse_order = bool(param_reverse_order)
    custom_headers = {}
    query_params = {
        "source_id": param_source_id,
        "timerange": param_timerange,
        "format": param_format.value if param_format else None,
        "codec": param_codec,
        "profile_id": param_profile_id,
        "label": param_label,
        "tag_values": param_tag_values,
        "tag_exists": param_tag_exists,
        "frame_width": param_frame_width,
        "frame_height": param_frame_height,
        "init_segments": param_init_segments,
        "reverse_order": reverse_order,
        "sort_by": param_sort_by.value if param_sort_by else None,
        "status": param_status.value if param_status else None,
        "collected_by_ids": param_collected_by_ids,
        "page": param_page,
        "limit": param_limit,
    }
    items, next_page, limit_used = query_flows(query_params)
    if param_timerange:
        # A Flow's timerange is derived from the segments table, not stored in
        # Neptune, so it is filtered here after each page is fetched. Skip pages
        # the filter empties entirely (up to MAX_TIMERANGE_FILTER_PAGES, to stay
        # within the API Gateway 29s limit) rather than returning an empty body
        # with a Link header; on the bound the empty page + Link is returned.
        timerange_filter = parse_timerange(param_timerange)

        def _matches_timerange(item):
            item_tr = TimeRange.from_str(get_flow_timerange(item["id"]))
            if timerange_filter.is_empty():
                return item_tr.is_empty()
            return not item_tr.intersect_with(timerange_filter).is_empty()

        items = [item for item in items if _matches_timerange(item)]
        pages_scanned = 1
        while (
            not items
            and next_page
            and pages_scanned < constants.MAX_TIMERANGE_FILTER_PAGES
        ):
            page_items, next_page, limit_used = query_flows(
                {**query_params, "page": next_page}
            )
            items = [item for item in page_items if _matches_timerange(item)]
            pages_scanned += 1
    if next_page:
        custom_headers["X-Paging-NextKey"] = str(next_page)
        custom_headers["Link"] = generate_link_url(app.current_event, str(next_page))
    if next_page or limit_used != param_limit:
        custom_headers["X-Paging-Limit"] = str(limit_used)
    custom_headers["X-Paging-Count"] = str(len(items))
    custom_headers["X-Paging-Reverse-Order"] = str(reverse_order)
    if app.current_event.request_context.http_method == "HEAD":
        return Response(
            status_code=HTTPStatus.OK.value,  # 200
            body=None,
            headers=custom_headers,
        )
    return Response(
        status_code=HTTPStatus.OK.value,  # 200
        content_type=content_types.APPLICATION_JSON,
        body=model_dump([Flowget(item) for item in items]),
        headers=custom_headers,
    )


@app.head("/flows/<flowId>")
@app.get("/flows/<flowId>")
@tracer.capture_method(capture_response=False)
def get_flow_by_id(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
    param_include_timerange: Annotated[
        Optional[bool], Query(alias="include_timerange")
    ] = None,
    param_timerange: Annotated[
        Optional[str], Query(alias="timerange", pattern=TIMERANGE_PATTERN)
    ] = None,
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if param_include_timerange:
        # With a timerange parameter, report the extent of the overlapping Segments
        item["timerange"] = (
            get_overlapping_timerange(flow_id, param_timerange)
            if param_timerange
            else get_flow_timerange(flow_id)
        )
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return model_dump(Flowget(item)), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>")
@tracer.capture_method(capture_response=False)
def put_flow_by_id(
    flow: Annotated[Flowput, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    if flow.root.id.root != flow_id:
        raise NotFoundError("The requested Flow ID in the path is invalid.")  # 404
    # profile_id is read from the raw body: when technical metadata is also
    # supplied the model resolves to a non-profile variant and drops profile_id.
    # An empty string means "unlink from Profile" (AppNote0020) and needs no
    # special handling: merge_flow clears the stored profile_id as it is absent.
    supplied_profile_id = (app.current_event.json_body or {}).get("profile_id")
    if supplied_profile_id:
        if not isinstance(flow.root, Flowput3):
            raise BadRequestError(
                "Bad request. When supplying a profile_id no metadata which can be contained in a Profile may also be provided."
            )  # 400
        try:
            profile = query_node("profile", supplied_profile_id)
        except ValueError as e:
            raise BadRequestError(
                "Bad request. The requested profile_id does not exist."
            ) from e  # 400
        # Materialise the Profile's technical metadata onto the Flow so reads look
        # the same however it was created. profile_id is stripped (no technical
        # variant carries it) and re-attached to the stored dict below.
        materialised = {**model_dump(flow.root), **profile["flow_metadata"]}
        materialised.pop("profile_id", None)
        flow = Flowput(**materialised)
    # Validate vfr vs frame_rate essence_parameters as pydantic model not able to enforce conditions
    if flow.root.format.value == Contentformat.urn_x_nmos_format_video.value:
        validate_frame_rate(model_dump(flow.root.essence_parameters))
    flow_root_dict = model_dump(flow.root)
    validate_raw_essence_parameters(
        flow_root_dict.get("codec"), flow_root_dict.get("essence_parameters", {})
    )
    try:
        existing_item = query_node(record_type, flow_id)
        if existing_item.get("read_only"):
            raise ForbiddenError(
                "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
            )  # 403
    except ValueError:
        existing_item = {}
    # Ensure format is not being changed but only for flow updates
    if (
        existing_item.get("format") is not None
        and existing_item.get("format") != flow.root.format.value
    ):
        raise BadRequestError(
            "Bad request. The format of the flow cannot be changed."
        )  # 400
    if not validate_flow_collection(flow_id, flow.root.flow_collection):
        raise BadRequestError("Bad request. Invalid flow collection.")  # 400
    # API spec states these fields should be ignored if given in a PUT request.
    for field in constants.FLOW_PUT_IGNORE_FIELDS:
        setattr(flow.root, field, None)
        existing_item.pop(field, None)
    now = datetime.now()
    if existing_item:
        flow.root.metadata_updated = now
    else:
        flow.root.created = now
    # Set these if not supplied
    username = get_username(app.current_event.request_context)
    if not flow.root.created_by and not existing_item:
        flow.root.created_by = username
    if not flow.root.updated_by and existing_item:
        flow.root.updated_by = username
    # Keep a client-supplied metadata_version on creation, or on update when it
    # differs from the existing one; otherwise each change gets a new version
    if flow.root.metadata_version is None or flow.root.metadata_version == (
        existing_item.get("metadata_version")
    ):
        flow.root.metadata_version = new_metadata_version()
    flow_dict = model_dump(flow)
    if supplied_profile_id:
        flow_dict["profile_id"] = supplied_profile_id
    item_dict = model_dump(Flowget(merge_source_flow(flow_dict, existing_item)))
    publish_event(
        (f"{record_type}s/updated" if existing_item else f"{record_type}s/created"),
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    if existing_item:
        return None, HTTPStatus.NO_CONTENT.value  # 204
    return item_dict, HTTPStatus.CREATED.value  # 201


@app.delete("/flows/<flowId>")
@tracer.capture_method(capture_response=False)
def delete_flow_by_id(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested Flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    # A Flow with no segments is deleted synchronously, otherwise return a delete request
    if TimeRange.from_str(get_flow_timerange(flow_id)).is_empty():
        # Resolve event resources before the delete removes the collected-by
        # edges webhook filters match on. sources/deleted takes only the
        # source-typed entries so it doesn't route to flow-filtered webhooks.
        event_resources = get_event_resources(item)
        source_id = delete_flow(flow_id)
        if source_id:
            publish_event(
                f"{record_type}s/deleted",
                {f"{record_type}_id": flow_id},
                event_resources,
            )
        # Delete source if no longer referenced by any other flows
        if check_delete_source(source_id):
            publish_event(
                "sources/deleted",
                {"source_id": source_id},
                [r for r in event_resources if r.startswith("tams:source")],
            )
        return None, HTTPStatus.NO_CONTENT.value  # 204
    # Create flow delete-request covering all time, so every segment is removed
    # regardless of how the stored segments are arranged
    item_dict = {
        **base_delete_request_dict(flow_id, app.current_event.request_context),
        "delete_flow": True,
        "timerange_to_delete": str(TimeRange.eternity()),
        "timerange_remaining": str(TimeRange.eternity()),
    }
    # Persist before enqueueing so the worker never receives a message for a
    # delete request that does not yet exist in Neptune.
    merge_delete_request(item_dict)
    put_message(del_queue, item_dict)
    return Response(
        status_code=HTTPStatus.ACCEPTED.value,  # 202
        content_type=content_types.APPLICATION_JSON,
        body=model_dump(Deletionrequest(**item_dict)),
        headers={
            "Location": f"https://{app.current_event.request_context.domain_name}{app.current_event.request_context.path.split('/flows/')[0]}/flow-delete-requests/{item_dict['id']}"
        },
    )


@app.head("/flows/<flowId>/tags")
@app.get("/flows/<flowId>/tags")
@tracer.capture_method(capture_response=False)
def get_flow_tags(flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)]):
    try:
        tags = query_node_tags(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return model_dump(Tags(tags)), HTTPStatus.OK.value  # 200


@app.head("/flows/<flowId>/tags/<name>")
@app.get("/flows/<flowId>/tags/<name>")
@tracer.capture_method(capture_response=False)
def get_flow_tag_value(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
    tag_name: Annotated[DecodedPathStr, Path(alias="name")],
):
    try:
        tags = query_node_tags(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow or tag does not exist.") from e  # 404
    if tag_name not in tags:
        raise NotFoundError("The requested flow or tag does not exist.")  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(tags[tag_name]), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/tags/<name>")
@tracer.capture_method(capture_response=False)
def put_flow_tag_value(
    tag_value: Annotated[str | list[str], Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
    tag_name: Annotated[DecodedPathStr, Path(alias="name")],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type,
        flow_id,
        username,
        {f"t.{opencypher_property_name(tag_name)}": json.dumps(tag_value)},
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/tags/<name>")
@tracer.capture_method(capture_response=False)
def delete_flow_tag_value(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
    tag_name: Annotated[DecodedPathStr, Path(alias="name")],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    if tag_name not in item["tags"]:
        raise NotFoundError("The requested flow ID in the path is invalid.")  # 404
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type,
        flow_id,
        username,
        {f"t.{opencypher_property_name(tag_name)}": None},
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/description")
@app.get("/flows/<flowId>/description")
@tracer.capture_method(capture_response=False)
def get_flow_description(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        description = query_node_property(record_type, flow_id, "description")
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(description), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/description")
@tracer.capture_method(capture_response=False)
def put_flow_description(
    description: Annotated[str, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.description": description}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/description")
@tracer.capture_method(capture_response=False)
def delete_flow_description(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.description": None}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/label")
@app.get("/flows/<flowId>/label")
@tracer.capture_method(capture_response=False)
def get_flow_label(flowId: Annotated[str, Path(pattern=UUID_PATTERN)]):
    try:
        label = query_node_property(record_type, flowId, "label")
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(label), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/label")
@tracer.capture_method(capture_response=False)
def put_flow_label(
    label: Annotated[str, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(record_type, flow_id, username, {"flow.label": label})
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/label")
@tracer.capture_method(capture_response=False)
def delete_flow_label(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(record_type, flow_id, username, {"flow.label": None})
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/flow_collection")
@app.get("/flows/<flowId>/flow_collection")
@tracer.capture_method(capture_response=False)
def get_flow_flow_collection(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        flow_collection = query_flow_collection(flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return (
        model_dump(
            Flowcollection([FlowcollectionItem(**item) for item in flow_collection])
        ),
        HTTPStatus.OK.value,
    )  # 200


@app.put("/flows/<flowId>/flow_collection")
@tracer.capture_method(capture_response=False)
def put_flow_flow_collection(
    flow_collection: Annotated[Flowcollection, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    if not validate_flow_collection(flow_id, flow_collection):
        raise BadRequestError("Bad request. Invalid flow collection.")  # 400
    username = get_username(app.current_event.request_context)
    item_dict = set_flow_collection(flow_id, username, model_dump(flow_collection))
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/flow_collection")
@tracer.capture_method(capture_response=False)
def delete_flow_flow_collection(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_flow_collection(flow_id, username, [])
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/max_bit_rate")
@app.get("/flows/<flowId>/max_bit_rate")
@tracer.capture_method(capture_response=False)
def get_flow_max_bit_rate(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        max_bit_rate = query_node_property(record_type, flow_id, "max_bit_rate")
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(max_bit_rate), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/max_bit_rate")
@tracer.capture_method(capture_response=False)
def put_flow_max_bit_rate(
    max_bit_rate: Annotated[StrictInt, Body(ge=0)],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.max_bit_rate": max_bit_rate}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/max_bit_rate")
@tracer.capture_method(capture_response=False)
def delete_flow_max_bit_rate(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.max_bit_rate": None}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/avg_bit_rate")
@app.get("/flows/<flowId>/avg_bit_rate")
@tracer.capture_method(capture_response=False)
def get_flow_avg_bit_rate(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        avg_bit_rate = query_node_property(record_type, flow_id, "avg_bit_rate")
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(avg_bit_rate), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/avg_bit_rate")
@tracer.capture_method(capture_response=False)
def put_flow_avg_bit_rate(
    avg_bit_rate: Annotated[StrictInt, Body(ge=0)],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    if item.get("profile_id"):
        raise BadRequestError(
            "Bad request. avg_bit_rate is inherited from the Flow's Profile and cannot be changed while linked. Unlink the Flow from the Profile first."
        )  # 400
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.avg_bit_rate": avg_bit_rate}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/avg_bit_rate")
@tracer.capture_method(capture_response=False)
def delete_flow_avg_bit_rate(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    if item.get("profile_id"):
        raise BadRequestError(
            "Bad request. avg_bit_rate is inherited from the Flow's Profile and cannot be changed while linked. Unlink the Flow from the Profile first."
        )  # 400
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.avg_bit_rate": None}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/read_only")
@app.get("/flows/<flowId>/read_only")
@tracer.capture_method(capture_response=False)
def get_flow_read_only(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        read_only = query_node_property(record_type, flow_id, "read_only")
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return bool(read_only), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/read_only")
@tracer.capture_method(capture_response=False)
def put_flow_read_only(
    read_only: Annotated[StrictBool, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    if not check_node_exists(record_type, flow_id):
        raise NotFoundError("The requested flow does not exist.")  # 404
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.read_only": read_only}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.head("/flows/<flowId>/status")
@app.get("/flows/<flowId>/status")
@tracer.capture_method(capture_response=False)
def get_flow_status(flowId: Annotated[str, Path(pattern=UUID_PATTERN)]):
    try:
        status = query_node_property(record_type, flowId, "status")
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if app.current_event.request_context.http_method == "HEAD":
        return None, HTTPStatus.OK.value  # 200
    return json.dumps(status), HTTPStatus.OK.value  # 200


@app.put("/flows/<flowId>/status")
@tracer.capture_method(capture_response=False)
def put_flow_status(
    status: Annotated[Flowstatus, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested Flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(
        record_type, flow_id, username, {"flow.status": status.value}
    )
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.delete("/flows/<flowId>/status")
@tracer.capture_method(capture_response=False)
def delete_flow_status(
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError(
            "The requested flow ID in the path is invalid."
        ) from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    username = get_username(app.current_event.request_context)
    item_dict = set_node_property(record_type, flow_id, username, {"flow.status": None})
    publish_event(
        f"{record_type}s/updated",
        {record_type: item_dict},
        get_event_resources(item_dict),
    )
    return None, HTTPStatus.NO_CONTENT.value  # 204


@app.post("/flows/<flowId>/storage")
@tracer.capture_method(capture_response=False)
def post_flow_storage_by_id(
    flow_storage_post: Annotated[Flowstoragepost, Body()],
    flow_id: Annotated[str, Path(alias="flowId", pattern=UUID_PATTERN)],
):
    if flow_storage_post.limit and flow_storage_post.object_ids:
        raise BadRequestError(
            "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
        )  # 400
    if flow_storage_post.storage_id:
        storage_backend = get_storage_backend(flow_storage_post.storage_id.root)
    else:
        storage_backend = get_default_storage_backend()
    if flow_storage_post.limit is None and flow_storage_post.object_ids is None:
        flow_storage_post.limit = constants.DEFAULT_PUT_LIMIT
    # Check if any object_ids already exist in the storage table
    if flow_storage_post.object_ids:
        for object_id in flow_storage_post.object_ids:
            get_item = storage_table.get_item(
                Key={"id": object_id},
                ProjectionExpression="id",
            )
            if get_item.get("Item"):
                raise BadRequestError(
                    "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
                )  # 400
    try:
        item = query_node(record_type, flow_id)
    except ValueError as e:
        raise NotFoundError("The requested flow does not exist.") from e  # 404
    if item.get("read_only"):
        raise ForbiddenError(
            "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        )  # 403
    flow: Flowget = Flowget(item)
    if flow.root.container is None:
        raise BadRequestError(
            "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
        )  # 400
    content_type = (
        flow_storage_post.content_type.root
        if flow_storage_post.content_type
        else flow.root.container
    )
    presigned = (
        True if flow_storage_post.presigned is None else flow_storage_post.presigned
    )
    flow_storage: Flowstorage = Flowstorage(
        media_objects=[
            get_put_url(content_type, storage_backend, presigned, object_id)
            for object_id in (
                flow_storage_post.object_ids or [None] * flow_storage_post.limit
            )
        ]
    )
    expire_at = int(
        (
            datetime.now() + timedelta(seconds=constants.MIN_OBJECT_TIMEOUT_SECS)
        ).timestamp()
    )
    for media_object in flow_storage.media_objects:
        storage_table.put_item(
            Item={
                "id": media_object.object_id,
                "flow_id": flow_id,
                "expire_at": expire_at,
                "storage_id": storage_backend["id"],
            }
        )
    return model_dump(flow_storage), HTTPStatus.CREATED.value  # 201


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
def get_put_url(content_type, storage_backend, presigned, object_id=None):
    if object_id is None:
        object_id = str(uuid.uuid4())
    if presigned:
        url = generate_presigned_url(
            "put_object",
            storage_backend["bucket_name"],
            object_id,
            ContentType=content_type,
        )
    else:
        url = direct_s3_url(
            storage_backend["bucket_name"], storage_backend["region"], object_id
        )
    return MediaObject(
        object_id=object_id,
        put_url=Httprequest.model_validate({"url": url, "content-type": content_type}),
        presigned=True if presigned else None,
    )


@tracer.capture_method(capture_response=False)
def get_event_resources(obj: dict) -> list:
    """Generate a list of event resources for the given flow object."""
    return enhance_resources(
        [
            f"tams:flow:{obj['id']}",
            f"tams:source:{obj['source_id']}",
            *set(
                f"tams:flow-collected-by:{c_id}" for c_id in obj.get("collected_by", [])
            ),
        ]
    )
