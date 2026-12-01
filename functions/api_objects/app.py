import base64
import json
import os
from http import HTTPStatus
from typing import Optional

from aws_lambda_powertools import Logger, Metrics, Tracer
from aws_lambda_powertools.event_handler import (
    APIGatewayRestResolver,
    CORSConfig,
    Response,
    content_types,
)
from aws_lambda_powertools.event_handler.exceptions import (
    BadRequestError,
    NotFoundError,
)
from aws_lambda_powertools.event_handler.openapi.exceptions import (
    RequestValidationError,
)
from aws_lambda_powertools.event_handler.openapi.params import Body, Path, Query
from aws_lambda_powertools.logging import correlation_paths
from aws_lambda_powertools.utilities.typing import LambdaContext
from dynamodb import (
    append_to_segment_list,
    list_storage_backends,
    page_targets_init_index,
    query_segments_by_init_object_id,
    query_segments_by_object_id,
    remove_get_url_by_label_from_segment,
    remove_storage_id_from_segment,
    storage_table,
)
from neptune import query_object_flows
from schema import Object, Uuid
from schema_extra import ValidatedObjectsinstancespost
from segment_get_urls import populate_get_urls
from typing_extensions import Annotated
from utils import (
    DecodedPathStr,
    generate_link_url,
    get_unique_get_urls,
    model_dump,
    parse_tag_parameters,
    put_message,
    reject_null_body_fields,
)

tracer = Tracer()
logger = Logger()
app = APIGatewayRestResolver(
    enable_validation=True, cors=CORSConfig(expose_headers=["*"])
)
app.use(middlewares=[reject_null_body_fields])
metrics = Metrics()

duplication_queue = os.environ["DUPLICATION_QUEUE_URL"]
s3_queue = os.environ["S3_QUEUE_URL"]


@app.head("/objects/<objectId>")
@app.get("/objects/<objectId>")
@tracer.capture_method(capture_response=False)
def get_objects_by_id(
    object_id: Annotated[DecodedPathStr, Path(alias="objectId")],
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
):
    param_tag_values, param_tag_exists = parse_tag_parameters(
        app.current_event.query_string_parameters
    )
    sb_tag_values, sb_tag_exists = parse_tag_parameters(
        app.current_event.query_string_parameters,
        value_prefixes=("storage_backend_tag",),
        exists_prefixes=("storage_backend_tag_exists",),
    )
    # An init Object is never a Segment's object_id; it is referenced
    # indirectly via init_object_id on Media Object Segments. Query the right
    # index: on a paged request the token itself indicates which index it came
    # from; otherwise try the media index first and fall back to init.
    if param_page is not None and page_targets_init_index(param_page):
        is_init_object = True
        query_segments = query_segments_by_init_object_id
    else:
        is_init_object = False
        query_segments = query_segments_by_object_id
    items, last_evaluated_key, limit_used = query_segments(
        object_id,
        limit=param_limit,
        page=param_page,
    )
    if not items and param_page is None:
        is_init_object = True
        query_segments = query_segments_by_init_object_id
        items, last_evaluated_key, limit_used = query_segments(
            object_id,
            limit=param_limit,
        )
    # An empty page does not distinguish a page beyond the final reference
    # from a nonexistent Object. Query the same index without the cursor to
    # verify existence and recover Object-global metadata.
    metadata_items = items
    if not metadata_items and param_page is not None:
        metadata_items, _, _ = query_segments(object_id, limit=1)
        if not metadata_items:
            alternate_query = (
                query_segments_by_object_id
                if is_init_object
                else query_segments_by_init_object_id
            )
            alternate_items, _, _ = alternate_query(object_id, limit=1)
            if alternate_items:
                raise BadRequestError("Invalid page parameter value")  # 400
    if not metadata_items:
        raise NotFoundError("The requested Object does not exist.")  # 404
    custom_headers = {}
    if last_evaluated_key:
        next_key = base64.b64encode(
            json.dumps(last_evaluated_key, default=int).encode("utf-8")
        ).decode("utf-8")
        custom_headers["X-Paging-NextKey"] = next_key
        custom_headers["Link"] = generate_link_url(app.current_event, next_key)
    # Always set Paging Limit header, as referenced_by_flows is always paged
    custom_headers["X-Paging-Limit"] = str(limit_used)
    if app.current_event.request_context.http_method == "HEAD":
        return Response(
            status_code=HTTPStatus.OK.value,  # 200
            content_type=content_types.APPLICATION_JSON,
            body=None,
            headers=custom_headers,
        )
    get_item = storage_table.get_item(
        Key={"id": object_id}, ProjectionExpression="flow_id, timerange"
    )
    if is_init_object:
        # An init Object is a first-class Object: its controlled location is
        # held in the referencing Segments' init_storage_ids and any
        # uncontrolled instances in init_get_urls.
        combined_item = {
            "object_id": object_id,
            "get_urls": get_unique_get_urls(metadata_items, attribute="init_get_urls"),
            "storage_ids": list(
                {
                    sid
                    for item in metadata_items
                    for sid in item.get("init_storage_ids", [])
                }
            ),
        }
    else:
        combined_item = {
            "object_id": object_id,
            "get_urls": get_unique_get_urls(metadata_items),
            "storage_ids": list(
                {
                    storage_id
                    for item in metadata_items
                    for storage_id in item.get("storage_ids", [])
                }
            ),
        }
    populate_get_urls(
        [combined_item],
        param_accept_get_urls,
        param_verbose_storage,
        param_accept_storage_ids,
        param_presigned,
        storage_backend_tag_values=sb_tag_values,
        storage_backend_tag_exists=sb_tag_exists,
    )
    # Build init_object if any segment references one (never for an init
    # Object itself, which has no init_object).
    init_object_data = None
    init_object_id = None
    if not is_init_object:
        init_object_id = next(
            (
                item.get("init_object_id")
                for item in metadata_items
                if "init_object_id" in item
            ),
            None,
        )
    if init_object_id:
        init_items = [item for item in metadata_items if "init_object_id" in item]
        init_combined = {
            "object_id": init_object_id,
            "get_urls": get_unique_get_urls(init_items, attribute="init_get_urls"),
            "storage_ids": list(
                {sid for item in init_items for sid in item.get("init_storage_ids", [])}
            ),
        }
        populate_get_urls(
            [init_combined],
            param_accept_get_urls,
            param_verbose_storage,
            param_accept_storage_ids,
            param_presigned,
            storage_backend_tag_values=sb_tag_values,
            storage_backend_tag_exists=sb_tag_exists,
        )
        init_object_data = {
            "id": init_object_id,
            "get_urls": init_combined.get("get_urls"),
        }
    # An init Object MUST NOT report a timerange or key_frame_count.
    if is_init_object:
        timerange = None
        key_frame_count = None
    else:
        timerange = get_item.get("Item", {}).get("timerange") or (
            metadata_items[0].get("object_timerange") or metadata_items[0]["timerange"]
        )
        key_frame_count = next(
            (
                item.get("key_frame_count")
                for item in metadata_items
                if "key_frame_count" in item
            ),
            None,
        )
    schema_item = Object(
        **{
            "id": object_id,
            "referenced_by_flows": set([item["flow_id"] for item in items]),
            "first_referenced_by_flow": get_item.get("Item", {}).get("flow_id"),
            "timerange": timerange,
            "get_urls": combined_item.get("get_urls"),
            "key_frame_count": key_frame_count,
            "init_object": init_object_data,
        }
    )
    # Filter referenced_by_flows by tag parameters if provided
    if param_tag_values or param_tag_exists:
        tagged_flows = query_object_flows(
            [flow_id.root for flow_id in schema_item.referenced_by_flows],
            {
                "tag_values": param_tag_values,
                "tag_exists": param_tag_exists,
            },
        )
        schema_item.referenced_by_flows = list(map(Uuid, tagged_flows))
    return Response(
        status_code=HTTPStatus.OK.value,  # 200
        content_type=content_types.APPLICATION_JSON,
        # referenced_by_flows is required, even when this page holds no references
        body=model_dump(
            schema_item, preserve_empty_list_fields={"referenced_by_flows"}
        ),
        headers=custom_headers,
    )


@app.post("/objects/<objectId>/instances")
@tracer.capture_method(capture_response=False)
def post_objects_by_id(
    object_instance: Annotated[ValidatedObjectsinstancespost, Body()],
    object_id: Annotated[DecodedPathStr, Path(alias="objectId")],
):
    items, is_init_object = resolve_object_segments(object_id)
    if len(items) == 0:
        raise NotFoundError("The Object does not exist.")  # 404
    # An init Object holds its instances in the init_ fields of the Segments
    # that reference it; a Media Object in the plain fields.
    storage_attr = "init_storage_ids" if is_init_object else "storage_ids"
    get_urls_attr = "init_get_urls" if is_init_object else "get_urls"
    existing_storage_ids = set(
        storage_id for item in items for storage_id in item.get(storage_attr, [])
    )
    if hasattr(object_instance.root, "storage_id"):
        if object_instance.root.storage_id.root in existing_storage_ids:
            raise BadRequestError(
                "The Object specified is already available on this Storage Backend."
            )  # 400
        if existing_storage_ids:
            put_message(
                duplication_queue,
                {
                    "object_id": object_id,
                    "destination_storage_id": object_instance.root.storage_id.root,
                    "is_init_object": is_init_object,
                },
            )
        else:
            raise BadRequestError(
                "The Object specified does not currently exist on controlled storage."
            )  # 400
    elif hasattr(object_instance.root, "url"):
        storage_backends = list_storage_backends()
        storage_labels = set(item["label"] for item in storage_backends)
        if object_instance.root.label and object_instance.root.label in storage_labels:
            raise BadRequestError(
                "The specified label is already in use by a storage backend."
            )  # 400
        existing_labels = set(
            get_url.get("label")
            for item in items
            for get_url in item.get(get_urls_attr, [])
        )
        if object_instance.root.label in existing_labels:
            raise BadRequestError(
                "The Object specified already exists with this label."
            )  # 400
        for item in items:
            append_to_segment_list(
                item, get_urls_attr, model_dump(object_instance.root)
            )
    else:
        raise BadRequestError("Unexpected request body content.")  # 400
    return None, HTTPStatus.CREATED.value  # 201


@app.delete("/objects/<objectId>/instances")
@tracer.capture_method(capture_response=False)
def delete_objects_by_id(
    object_id: Annotated[DecodedPathStr, Path(alias="objectId")],
    param_label: Annotated[Optional[str], Query(alias="label")] = None,
    param_storage_id: Annotated[Optional[str], Query(alias="storage_id")] = None,
):
    if not param_label and not param_storage_id:
        raise BadRequestError(
            "One of 'label' or 'storage_id' query parameters must be specified."
        )  # 400
    items, is_init_object = resolve_object_segments(object_id)
    if len(items) == 0:
        raise NotFoundError("The requested Object ID in the path is invalid.")  # 404
    storage_attr = "init_storage_ids" if is_init_object else "storage_ids"
    get_urls_attr = "init_get_urls" if is_init_object else "get_urls"

    # Filter items based on storage_id and/or label
    if param_storage_id:
        items = [
            item for item in items if param_storage_id in item.get(storage_attr, [])
        ]
    if param_label:
        items = [
            item
            for item in items
            if any(
                get_url.get("label") == param_label
                for get_url in item.get(get_urls_attr, [])
            )
        ]

    # Check if relevant items exist
    if len(items) == 0:
        raise NotFoundError(
            "The label or storage_id supplied do not exist for the Object ID in the path."
        )  # 404

    storage_ids = list(
        {storage_id for item in items for storage_id in item.get(storage_attr, [])}
    )
    get_urls = get_unique_get_urls(items, attribute=get_urls_attr)

    # Check if deleting last storage_id instance
    if param_storage_id and storage_ids == [param_storage_id] and not get_urls:
        raise BadRequestError(
            "All instances would be deleted. Use flow segment deletion instead."
        )  # 400

    # Check if deleting last get_url instance
    if param_label and (
        not storage_ids
        and len(get_urls) == 1
        and get_urls[0].get("label") == param_label
    ):
        raise BadRequestError(
            "All instances would be deleted. Use flow segment deletion instead."
        )  # 400

    # Update flow segments
    for item in items:
        if param_storage_id:
            remove_storage_id_from_segment(
                item, param_storage_id, attribute=storage_attr
            )
        if param_label:
            remove_get_url_by_label_from_segment(
                item, param_label, attribute=get_urls_attr
            )

    if param_storage_id:
        # Send message to S3 SQS to delete item if no longer in use
        put_message(
            s3_queue,
            [
                [
                    object_id,
                    [param_storage_id],
                ]
            ],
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
    raise BadRequestError(ex.errors())  # 400


@tracer.capture_method(capture_response=False)
def resolve_object_segments(object_id: str) -> tuple[list, bool]:
    """Resolve the Segments that reference an Object, from either index.

    Returns (segments, is_init_object). An Object is a Media Object if any
    Segment carries it as object_id; otherwise it is an init Object if any
    Segment carries it as init_object_id. Empty list means it does not exist.
    """
    items, _, _ = query_segments_by_object_id(object_id, fetch_all=True)
    if items:
        return items, False
    init_items, _, _ = query_segments_by_init_object_id(object_id, fetch_all=True)
    return init_items, True
