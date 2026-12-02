import json
import math
import os
import time
import urllib.parse
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from itertools import batched
from typing import Annotated

import boto3

# pylint: disable=no-member
import constants
from aws_lambda_powertools import Tracer
from aws_lambda_powertools.event_handler.exceptions import (
    BadRequestError,
    ForbiddenError,
    NotFoundError,
)
from aws_lambda_powertools.event_handler.openapi.exceptions import (
    RequestValidationError,
)
from aws_lambda_powertools.utilities.data_classes import APIGatewayProxyEvent
from aws_lambda_powertools.utilities.data_classes.api_gateway_proxy_event import (
    APIGatewayEventRequestContext,
)
from botocore.config import Config
from mediatimestamp.immutable import TimeRange, Timestamp
from params import essence_params
from pydantic import AfterValidator, BaseModel, ValidationError
from schema import FailedSegment, Flowsegmentpost, Urltaglist

tracer = Tracer()

# API Gateway passes the path still percent-encoded (e.g. "/" as %2F), so string
# path parameters that may contain such characters use this type to decode them
DecodedPathStr = Annotated[str, AfterValidator(urllib.parse.unquote)]

events = boto3.client("events")
sqs = boto3.client("sqs")
lmda = boto3.client("lambda")
s3 = boto3.client(
    "s3",
    config=Config(
        signature_version="s3v4",
        s3={"addressing_style": "virtual"},
    ),
    # Addressing style is required to ensure pre-signed URLs work as soon as the bucket is created.
    # SigV4 is pinned so pre-signed URLs are consistent across regions (some regions,
    # e.g. eu-west-1, otherwise default to the deprecated SigV2).
)


@tracer.capture_method(capture_response=False)
def base_delete_request_dict(
    flow_id: str, request_context: APIGatewayEventRequestContext
) -> dict:
    """Returns a base delete request dict"""
    now = datetime.now().strftime(constants.DATETIME_FORMAT)
    return {
        "id": str(uuid.uuid4()),
        "created": now,
        "updated": now,
        "status": "created",
        "flow_id": flow_id,
        "created_by": get_username(request_context),
        # Internal; carried on the SQS message only (see merge_delete_request)
        constants.DELETE_REQUEST_ACCEPTED_AT: time.time_ns(),
    }


def new_metadata_version() -> str:
    """Returns a new Flow metadata_version: a random UUID, unique to each change"""
    return str(uuid.uuid4())


@tracer.capture_method(capture_response=False)
def generate_link_url(current_event: APIGatewayProxyEvent, page_value: str) -> str:
    """Generates a link URL relative to the API Gateway request that calls it"""
    host = current_event.request_context.domain_name
    path = current_event.request_context.path
    # API Gateway supplies decoded query values, so re-encode them; commas are
    # left as-is since they only ever separate list values
    params = {
        k: v
        for k, v in (current_event.query_string_parameters or {}).items()
        if k != "page"
    }
    params["page"] = page_value
    query_string = urllib.parse.urlencode(
        params, quote_via=urllib.parse.quote, safe=","
    )
    return f'<https://{host}{path}?{query_string}>; rel="next"'


@tracer.capture_method(capture_response=False)
def get_message_batches(items: list) -> list:
    """Split a list of items into a list of batches all smaller than the defined maximum message size"""
    if len(items) == 0:
        return []
    batch_count = math.ceil(
        len(json.dumps(items, default=str)) / constants.MAX_MESSAGE_SIZE
    )
    batch_size = math.ceil(len(items) / batch_count)
    return list(batched(items, batch_size))


@tracer.capture_method(capture_response=False)
def put_message_batches(queue: str, items: list) -> list:
    """Batch sends a list of message items to the specified queue url"""
    for message in get_message_batches(items):
        sqs.send_message(
            QueueUrl=queue,
            MessageBody=json.dumps(message),
        )


@tracer.capture_method(capture_response=False)
def get_username(request_context: APIGatewayEventRequestContext) -> str:
    """Extract username from the request context authorizer"""
    return request_context.authorizer.raw_event["username"]


@tracer.capture_method(capture_response=False)
def get_auth_classes(request_context: APIGatewayEventRequestContext) -> set[str]:
    """Extract authorization classes from the request context authorizer"""
    auth_classes = request_context.authorizer.raw_event.get("auth_classes", "[]")
    return set(json.loads(auth_classes))


@tracer.capture_method(capture_response=False)
def get_scopes(request_context: APIGatewayEventRequestContext) -> set[str]:
    """Extract OAuth scopes from the request context authorizer"""
    scopes = request_context.authorizer.raw_event.get("scopes", "[]")
    return set(json.loads(scopes))


@tracer.capture_method(capture_response=False)
def is_admin(request_context: APIGatewayEventRequestContext) -> bool:
    """Check if the request has admin scope"""
    return constants.ADMIN_SCOPE in get_scopes(request_context)


@tracer.capture_method(capture_response=False)
def check_entity_authorization(
    request_context: APIGatewayEventRequestContext, entity: dict
) -> bool:
    """Check if user is authorized to access the entity based on auth_classes"""
    if is_admin(request_context):
        return True

    entity_auth_classes = entity.get("tags", {}).get("auth_classes")
    if entity_auth_classes is None:
        return False

    if isinstance(entity_auth_classes, str):
        entity_auth_classes = [entity_auth_classes]

    user_auth_classes = get_auth_classes(request_context)
    return bool(set(user_auth_classes) & set(entity_auth_classes))


@tracer.capture_method(capture_response=False)
def require_entity_authorization(
    request_context: APIGatewayEventRequestContext, entity: dict
) -> None:
    """Raise ForbiddenError if user is not authorized to access the entity"""
    if not check_entity_authorization(request_context, entity):
        raise ForbiddenError("You do not have permission to access this resource")


@tracer.capture_method(capture_response=False)
def apply_auth_classes_filter(
    request_context: APIGatewayEventRequestContext, tag_values: dict
) -> dict:
    """Apply auth_classes filtering to tag_values for list queries (admin bypass, None if no access)"""
    # Admin bypass - no filtering needed
    if is_admin(request_context):
        return tag_values

    user_classes = get_auth_classes(request_context)

    if "auth_classes" in tag_values:
        user_requested = set(tag_values["auth_classes"].split(","))
        allowed_classes = user_requested & user_classes
    else:
        allowed_classes = user_classes

    if allowed_classes:
        tag_values["auth_classes"] = ",".join(allowed_classes)
    else:
        # Set value to "sentinel" value of None so that we can detect that the query should not be executed by the caller
        tag_values["auth_classes"] = None

    return tag_values


@tracer.capture_method(capture_response=False)
def require_auth_classes_tag_update_permission(
    request_context: APIGatewayEventRequestContext,
    existing_entity: dict,
    new_auth_classes: list[str] | str,
) -> None:
    """Raise ForbiddenError if user lacks permission to update auth_classes tag"""
    if is_admin(request_context):
        return

    if isinstance(new_auth_classes, str):
        new_auth_classes = [new_auth_classes]

    user_classes = get_auth_classes(request_context)
    existing_auth_classes = existing_entity.get("tags", {}).get("auth_classes")

    if existing_auth_classes:
        if isinstance(existing_auth_classes, str):
            existing_auth_classes = [existing_auth_classes]
        # Check if there is at least one common auth_class
        if not user_classes & set(existing_auth_classes):
            raise ForbiddenError(
                "You must have access to existing auth_classes to modify this tag"
            )

    # If setting auth_classes check if there is at least one common auth_class
    if new_auth_classes and not user_classes & set(new_auth_classes):
        raise ForbiddenError(
            "You must have access to at least one of the new auth_classes"
        )


@tracer.capture_method(capture_response=False)
def model_dump(
    model: BaseModel | list[BaseModel],
    preserve_empty_list_fields: set[str] | None = None,
    **kwargs: None | dict,
) -> dict | list:
    """Dumps a pydantic model to a dict, removing null and other "empty" keys

    Args:
        model: The Pydantic model or list of models to dump
        preserve_empty_list_fields: Set of field names where empty lists [] should be
        preserved if they were explicitly set (checked via model_fields_set)
        **kwargs: Additional arguments passed to model.model_dump()
    """
    if isinstance(model, list):
        model_dict = [
            model_dump(m, preserve_empty_list_fields, **kwargs) for m in model
        ]
    else:
        args = {"by_alias": True, "exclude_unset": True, "exclude_none": True, **kwargs}
        model_dict = model.model_dump(mode="json", **args)
        # Track which fields were explicitly set to [] and should be preserved
        fields_to_restore = set()
        if preserve_empty_list_fields:
            for field_name in preserve_empty_list_fields:
                if (
                    field_name in model.model_fields_set
                    and hasattr(model, field_name)
                    and getattr(model, field_name) == []
                ):
                    fields_to_restore.add(field_name)
        remove_null(model_dict)
        # Restore explicitly set empty lists for specified fields
        for field_name in fields_to_restore:
            model_dict[field_name] = []
    return model_dict


def parse_timerange(value: str) -> TimeRange:
    """Parses a client-supplied TimeRange string.

    mediatimestamp ignores the brackets on a single-timestamp range, reading e.g.
    "(5:0)" or "[5:0)" as the instant "[5:0]". A single timestamp with an
    exclusive bracket contains no time, so it is returned as the empty range.
    """
    if "_" not in value and (value.startswith("(") or value.endswith(")")):
        return TimeRange.never()
    return TimeRange.from_str(value)


@tracer.capture_method(capture_response=False)
def count_items_within_response_size(items: list, max_bytes: int | None = None) -> int:
    """Returns how many leading items fit within max_bytes of a Lambda response.

    Each item is measured as JSON, then escaped as it is once the response body
    is embedded in the Lambda proxy response. At least one item is always
    counted, so paging always moves forward.
    """
    if max_bytes is None:
        max_bytes = constants.MAX_RESPONSE_ITEMS_BYTES
    total = 0
    for count, item in enumerate(items):
        total += len(json.dumps(json.dumps(item, default=str)))
        if count > 0 and total > max_bytes:
            return count
    return len(items)


@tracer.capture_method(capture_response=False)
def pop_outliers(timerange: TimeRange, items: list) -> list:
    """Return only the items whose timerange is completely covered by the supplied TimeRange.

    Every item is checked, not just the ends of the list: both ends can
    partially overlap at once, and results from the object-id-index are not
    ordered by time.
    """
    return [
        item
        for item in items
        if timerange.contains_subrange(TimeRange.from_str(item["timerange"]))
    ]


@tracer.capture_method(capture_response=False)
def remove_null(obj: dict | list) -> None:
    """Removes null and other "empty" keys from a dict/list recursively"""
    if isinstance(obj, list):
        for i in obj:
            remove_null(i)
    elif isinstance(obj, dict):
        for k, v in list(obj.items()):
            # essence_parameters is required, even when empty, for all but multi Flows
            if (
                k == "essence_parameters"
                and v == {}
                and obj.get("format") != "urn:x-nmos:format:multi"
            ):
                continue
            if v is None or v == {} or v == []:
                obj.pop(k)
            elif isinstance(v, str):
                for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S.%f"):
                    try:
                        dt = datetime.strptime(v, fmt)
                        obj[k] = dt.astimezone(timezone.utc).strftime(
                            constants.DATETIME_FORMAT
                        )
                    except ValueError:
                        pass
            else:
                remove_null(v)


@tracer.capture_method(capture_response=False)
def parse_tag_parameters(
    params: dict | None,
    value_prefixes: tuple[str, ...] = ("tag", "flow_tag"),
    exists_prefixes: tuple[str, ...] = ("tag_exists", "flow_tag_exists"),
) -> tuple[dict, dict]:
    """Parse Tags Value and Exist parameters from request query string parameters.

    value_prefixes / exists_prefixes select which query parameter prefixes are
    treated as tag-value and tag-existence filters. The defaults handle the
    tag.{name} / tag_exists.{name} (and flow_ aliases) used by most endpoints;
    a caller filtering on a different namespace -- e.g. storage_backend_tag.{name}
    -- passes its own prefixes so the two do not collide on one request. Prefixes
    are matched exactly, so "storage_backend_tag" is never mistaken for "tag".
    """
    values = {}
    exists = {}
    if params is None:
        return (values, exists)
    for key, value in params.items():
        try:
            key_prefix, key_name = key.split(".", 1)
        except ValueError:
            continue  # Key's without a "." cannot be tag keys so continue
        if key_prefix in value_prefixes:
            try:
                Urltaglist.model_validate(value)
            except ValidationError as ex:
                raise BadRequestError(
                    [
                        {**error, "loc": ["query", key]}
                        for error in ex.errors(include_url=False, include_context=False)
                    ]
                ) from ex  # 400
            values[key_name] = value
        elif key_prefix in exists_prefixes:
            if value.lower() in ("true", "false"):
                exists[key_name] = value.lower() == "true"
            else:
                raise BadRequestError(
                    [
                        {
                            "type": "bool_parsing",
                            "loc": ["query", key],
                            "msg": "Input should be a valid boolean, unable to interpret input",
                            "input": value,
                            "url": "https://errors.pydantic.dev/2.10/v/bool_parsing",
                        }
                    ]
                )  # 400
    return (values, exists)


@tracer.capture_method(capture_response=False)
def tags_match(item_tags: dict, tag_values: dict, tag_exists: dict) -> bool:
    """Return True if an item's tags satisfy the given value and existence filters.

    Mirrors the OpenCypher tag matching in parse_api_gw_parameters, but in Python
    for tags held outside Neptune (e.g. Storage Backend tags in DynamoDB):
      - value filters are comma-separated lists matched as OR; a match is on a
        whole value, never a substring;
      - where the tag's stored value is a list, a match on any member counts;
      - an existence filter requires the tag to be present (True) or absent
        (False).
    All supplied filters must hold (AND across tag names).
    """
    item_tags = item_tags or {}
    for tag_name, tag_value in tag_values.items():
        if tag_name not in item_tags:
            return False
        wanted = {v.strip() for v in tag_value.split(",")}
        stored = item_tags[tag_name]
        stored_set = set(stored) if isinstance(stored, list) else {stored}
        if wanted.isdisjoint(stored_set):
            return False
    for tag_name, must_exist in tag_exists.items():
        if (tag_name in item_tags) != must_exist:
            return False
    return True


@tracer.capture_method(capture_response=False)
def json_number(x: any) -> float | int:
    """Returns a numeric value as the int of float based upon whether it contains a decimal point"""
    f = float(x)
    if f.is_integer():
        return int(f)
    return f


@tracer.capture_method(capture_response=False)
def serialise_neptune_obj(obj: dict, key_prefix: str = "") -> dict:
    """Return a new dict with properties of type dict/list serialised into string"""
    serialised = {}
    for k, v in obj.items():
        if isinstance(v, (list, dict)):
            serialised[
                f"{key_prefix}{opencypher_property_name(constants.SERIALISE_PREFIX + k)}"
            ] = json.dumps(v, default=json_number) if v or v == [] else None
        else:
            serialised[f"{key_prefix}{opencypher_property_name(k)}"] = v
    return serialised


@tracer.capture_method(capture_response=False)
def deserialise_neptune_obj(obj: dict) -> dict:
    """Return a new dict with serialised properties deserialised into dict/list"""
    deserialised = {}
    for prop_name, prop_value in obj.items():
        if prop_name == "tags":
            deserialised["tags"] = deserialize_tags_dict(prop_value)
        elif prop_name.startswith(constants.SERIALISE_PREFIX):
            actual_name = prop_name[len(constants.SERIALISE_PREFIX) :]
            deserialised[actual_name] = json.loads(prop_value)
        elif isinstance(prop_value, dict):
            deserialised[prop_name] = deserialise_neptune_obj(prop_value)
        elif prop_name in ("flow_collection", "source_collection") and isinstance(
            prop_value, list
        ):
            # Items carry the collected_by edge's `index` (set by
            # generate_flow_collection_query); sort by it, then strip it.
            items = [deserialise_neptune_obj(item) for item in prop_value]
            items.sort(key=lambda item: item.get("index", 0))
            for item in items:
                item.pop("index", None)
            deserialised[prop_name] = items
        elif isinstance(prop_value, list):
            # Recurse into dict elements (e.g. flow_collection / source_collection
            # items) so their serialised properties are deserialised. Scalar
            # elements (e.g. collected_by ids) are left untouched.
            deserialised[prop_name] = [
                deserialise_neptune_obj(item) if isinstance(item, dict) else item
                for item in prop_value
            ]
        else:
            deserialised[prop_name] = prop_value
    return deserialised


@tracer.capture_method(capture_response=False)
def parse_essence_parameter(
    key: str, value, essence_properties: dict, where_literals: list
) -> None:
    """Adds an essence parameter filter as a property match or where literal"""
    match essence_params[key]:
        case "int":
            essence_properties[key] = int(value)
        case "float":
            essence_properties[key] = float(value)
        case "bool":
            if value if isinstance(value, bool) else str(value).lower() == "true":
                essence_properties[key] = True
            else:
                # Omitted boolean essence parameters are treated as false
                where_literals.append(f"(e.{key} IS NULL OR e.{key} = false)")


@tracer.capture_method(capture_response=False)
def parse_api_gw_parameters(query_parameters: dict) -> tuple[defaultdict, list]:
    """Parses API Gateway parameters into the structure used by OpenCypher query"""
    where_literals = []
    return_dict = defaultdict(dict)
    for key, value in query_parameters.items():
        if value is not None:
            if key in essence_params:
                parse_essence_parameter(
                    key, value, return_dict["essence_properties"], where_literals
                )
            elif key == "tag_values":
                for tag_name, tag_value in value.items():
                    prop_name = opencypher_property_name(tag_name)
                    # Add quotes around each value to ensure partial matches are not found
                    query_values = [f'"{v.strip()}"' for v in tag_value.split(",")]
                    conditions = [
                        f"t.{prop_name} CONTAINS {json.dumps(qv)}"
                        for qv in query_values
                    ]
                    where_literals.append(f"({' OR '.join(conditions)})")
            elif key == "tag_exists":
                for tag_name, tag_exists in value.items():
                    prop_name = opencypher_property_name(tag_name)
                    operator = "IS NOT NULL" if tag_exists else "IS NULL"
                    where_literals.append(f"t.{prop_name} {operator}")
            else:
                return_dict["properties"][key] = value
    return return_dict, where_literals


def find_null_path(obj, path: tuple = ()) -> tuple | None:
    """Returns the path to the first null value in a parsed JSON document, or None"""
    if obj is None:
        return path
    if isinstance(obj, dict):
        items = obj.items()
    elif isinstance(obj, list):
        items = enumerate(obj)
    else:
        return None
    for key, value in items:
        null_path = find_null_path(value, (*path, key))
        if null_path is not None:
            return null_path
    return None


def reject_null_body_fields(app, next_middleware):
    """Powertools middleware rejecting explicit nulls in POST/PUT request bodies.

    No TAMS schema is nullable: optional fields may be omitted but never null.
    The generated models cannot tell the two apart, so this enforces it.
    """
    event = app.current_event
    if event.http_method in ("POST", "PUT") and event.body:
        try:
            body = event.json_body
        except ValueError:
            body = None  # Invalid JSON is reported by request validation
        null_path = find_null_path(body) if body is not None else None
        if null_path is not None:
            raise BadRequestError(
                [
                    {
                        "type": "null_not_allowed",
                        "loc": ["body", *null_path],
                        "msg": "Input should not be null; omit optional fields instead",
                        "input": None,
                    }
                ]
            )  # 400
    return next_middleware(app)


@tracer.capture_method(capture_response=False)
def raise_validation_error(ex: RequestValidationError, http_method: str) -> None:
    """Raises the TAMS error for a request validation failure.

    A malformed path ID on a GET, HEAD or DELETE is reported as 404, since TAMS
    defines no 400 response for most of those operations.
    """
    errors = ex.errors()
    if http_method in ("GET", "HEAD", "DELETE") and all(
        (error.get("loc") or [None])[0] == "path" for error in errors
    ):
        raise NotFoundError("The requested ID in the path is invalid.")  # 404
    raise BadRequestError(errors)  # 400


@tracer.capture_method(capture_response=False)
def filter_dict(obj: dict, keys: set) -> dict:
    """Returns a dictionary with specific keys removed"""
    return {k: v for k, v in obj.items() if k not in keys}


@tracer.capture_method(capture_response=False)
def publish_event(detail_type: str, details: dict, resources) -> None:
    """Publishes the supplied events to an EventBridge EventBus"""
    events.put_events(
        Entries=[
            {
                "Source": "tams.api",
                "EventBusName": os.environ["EVENT_BUS"],
                "DetailType": detail_type,
                "Time": datetime.now(),
                "Detail": json.dumps(details),
                "Resources": resources,
            }
        ],
    )


@tracer.capture_method(capture_response=False)
def put_message(queue: str, item: dict, delay_seconds: int = 0) -> None:
    """Publishs a message to SQS, optionally delaying its delivery"""
    sqs.send_message(
        QueueUrl=queue,
        MessageBody=json.dumps(item),
        DelaySeconds=delay_seconds,
    )


@tracer.capture_method(capture_response=False)
def generate_presigned_url(
    method: str, bucket: str, key: str, **kwargs: None | dict
) -> str:
    """Generates an S3 pre-signed URL"""
    url = s3.generate_presigned_url(
        ClientMethod=method,
        Params={
            "Bucket": bucket,
            "Key": key,
            **kwargs,
        },
        ExpiresIn=constants.MIN_PRESIGNED_URL_TIMEOUT_SECS,
    )
    return url


@tracer.capture_method(capture_response=False)
def direct_s3_url(bucket_name: str, region: str, object_id: str) -> str:
    """Builds a direct (non-presigned) S3 object URL."""
    return f"https://{bucket_name}.s3.{region}.amazonaws.com/{object_id}"


@tracer.capture_method(capture_response=False)
def generate_failed_segment(
    object_id: str, timerange: str, message: str
) -> FailedSegment:
    """Generates a FailedSegment object for a specific object and error message"""
    return FailedSegment(
        **{
            "object_id": object_id,
            "timerange": timerange,
            "error": {
                "type": "BadRequestError",
                "summary": message,
                "time": datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        }
    )


@tracer.capture_method(capture_response=False)
def get_default_value(value) -> dict | list | None:
    """Return appropriate default value based on input type."""
    if isinstance(value, dict):
        return {}
    elif isinstance(value, list):
        return []
    else:
        return None


@tracer.capture_method(capture_response=False)
def opencypher_property_name(name: str) -> str:
    """Returns a safe OpenCypher property name, wrapping in backticks and escaping existing backticks if needed."""
    return f"`{name.replace('`', '``')}`"


@tracer.capture_method(capture_response=False)
def deserialize_tags_dict(tags_dict: dict) -> dict:
    """Deserialize all values in a tags dictionary"""
    return {key: json.loads(value) for key, value in tags_dict.items()}


@tracer.capture_method(capture_response=False)
def serialise_tags_dict(tags: dict, key_prefix: str = "") -> dict:
    """Return a new dict with tag values always serialised into JSON strings"""
    serialised = {}
    for k, v in tags.items():
        serialised[f"{key_prefix}{opencypher_property_name(k)}"] = (
            json.dumps(v) if v is not None else None
        )
    return serialised


@tracer.capture_method(capture_response=False)
def validate_frame_rate(video_essence_parameters: dict) -> None:
    vfr = video_essence_parameters.get("vfr", False)
    if vfr and video_essence_parameters.get("frame_rate"):
        raise BadRequestError(
            "When vfr is true, the frame rate of the Flow is variable and frame_rate MUST NOT be set."
        )  # 400
    if not vfr and not video_essence_parameters.get("frame_rate"):
        raise BadRequestError(
            "When vfr is false or omitted, the frame rate of the Flow is fixed and frame_rate MUST be set."
        )  # 400


@tracer.capture_method(capture_response=False)
def validate_raw_essence_parameters(
    codec: str | None, essence_parameters: dict
) -> None:
    """Enforce the uncompressed (raw) codec rules the TAMS schema can only state in descriptions"""
    if codec not in constants.RAW_CODECS:
        return
    bit_depth = essence_parameters.get("bit_depth")
    if bit_depth is None:
        raise BadRequestError(
            f"When codec is {codec}, essence_parameters.bit_depth MUST be set."
        )  # 400
    if codec == "audio/x-raw-float" and bit_depth not in (32, 64):
        raise BadRequestError(
            f"When codec is {codec}, essence_parameters.bit_depth MUST be 32 or 64."
        )  # 400
    unc_type = essence_parameters.get("unc_parameters", {}).get("unc_type")
    if unc_type is None:
        raise BadRequestError(
            f"When codec is {codec}, essence_parameters.unc_parameters.unc_type MUST be set."
        )  # 400
    if unc_type in constants.YUV_UNC_TYPES:
        for key in ("horiz_chroma_subs", "vert_chroma_subs"):
            if essence_parameters.get(key) is None:
                raise BadRequestError(
                    f"When unc_type is {unc_type}, essence_parameters.{key} MUST be set."
                )  # 400


@tracer.capture_method(capture_response=False)
def get_unique_get_urls(items: list[dict], attribute: str = "get_urls") -> list[dict]:
    """Extract unique GET URLs from a list of items containing get_urls arrays.

    `attribute` selects the source list ("get_urls" for a Media Object,
    "init_get_urls" for an init Object).
    """
    seen = set()
    unique_get_urls = []
    for item in items:
        for get_url in item.get(attribute, []):
            key = json.dumps(get_url, sort_keys=True)
            if key not in seen:
                seen.add(key)
                unique_get_urls.append(get_url)
    return unique_get_urls


@tracer.capture_method(capture_response=False)
def calculate_object_timerange(segment: Flowsegmentpost) -> str:
    """Calculate object_timerange from segment fields"""
    if segment.object_timerange:
        return segment.object_timerange.root
    if segment.ts_offset:
        offset = Timestamp.from_str(segment.ts_offset.root)
        timerange = TimeRange.from_str(segment.timerange.root)
        return str(
            TimeRange(
                timerange.start - offset,
                timerange.end - offset,
                timerange.inclusivity,
            )
        )
    return segment.timerange.root
