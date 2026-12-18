# pylint: disable=too-many-lines
import json
import os
from collections import defaultdict
from datetime import datetime, timezone

import boto3

# pylint: disable=no-member
import constants
import cymple
from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.event_handler.exceptions import BadRequestError
from aws_lambda_powertools.utilities.data_classes.event_bridge_event import (
    EventBridgeEvent,
)
from cymple import QueryBuilder
from deepdiff import DeepDiff
from schema import Flowcollection, Source
from schema_extra import Webhookfull
from utils import (
    deserialise_neptune_obj,
    deserialize_tags_dict,
    filter_dict,
    get_default_value,
    model_dump,
    new_metadata_version,
    opencypher_property_name,
    parse_api_gw_parameters,
    publish_event,
    serialise_neptune_obj,
    serialise_tags_dict,
)

logger = Logger()
tracer = Tracer()

neptune = boto3.client(
    "neptunedata",
    region_name=os.environ["AWS_REGION"],
    endpoint_url=f"https://{os.environ.get('NEPTUNE_ENDPOINT', 'localhost')}:8182",
)
qb = QueryBuilder()


@tracer.capture_method(capture_response=False)
def execute_open_cypher_query(query: str) -> dict:
    """Executes the supplied OpenCypher query against the Neptune Database"""
    logger.info(query)
    return neptune.execute_open_cypher_query(openCypherQuery=query)


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_source_query(
    properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified Source"""
    query = (
        qb.match()
        .node(ref_name="f", labels="flow", properties=properties.get("flow", {}))
        .related_to(label="represents")
        .node(
            ref_name="source",
            labels="source",
            properties=properties.get("source", {}),
        )
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
    )
    if set_dict:
        query = query.set(set_dict).with_("*")
    if len(where_literals) > 0:
        query = query.where_literal(" AND ".join(where_literals))
    query = (
        query.match_optional()
        .node(ref_name="f")
        .related_from(ref_name="c", label="collected_by")
        .node(labels="flow")
        .related_to(label="represents")
        .node(ref_name="sc", labels="source")
        .match_optional()
        .node(ref_name="f")
        .related_to(label="collected_by")
        .node(labels="flow")
        .related_to(label="represents")
        .node(ref_name="cb", labels="source")
    )
    return query


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_flow_query(
    properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified Flow"""
    query = (
        qb.match()
        .node(
            ref_name="flow",
            labels="flow",
            properties=properties.get("flow", {}),
        )
        .related_to(label="represents")
        .node(
            ref_name="s",
            labels="source",
            properties=properties.get("source", {}),
        )
        .match()
        .node(ref_name="flow")
        .related_to(label="has_essence_parameters")
        .node(
            ref_name="e",
            labels="essence_parameters",
            properties=properties.get("essence_parameters", {}),
        )
        .match()
        .node(ref_name="flow")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
    )
    if set_dict:
        query = query.set(set_dict).with_("*")
    if len(where_literals) > 0:
        query = query.where_literal(" AND ".join(where_literals))
    query = (
        query.match_optional()
        .node(ref_name="flow")
        .related_from(ref_name="c", label="collected_by")
        .node(ref_name="fc", labels="flow")
        .match_optional()
        .node(ref_name="flow")
        .related_to(label="collected_by")
        .node(ref_name="cb", labels="flow")
    )
    return query


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_delete_request_query(
    properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified Delete Request"""
    query = (
        qb.match()
        .node(
            ref_name="delete_request",
            labels="delete_request",
            properties=properties.get("delete_request", {}),
        )
        .related_to(label="has_error")
        .node(ref_name="e", labels="error", properties=properties.get("error", {}))
    )
    if set_dict:
        query = query.set(set_dict).with_("*")
    if len(where_literals) > 0:
        query = query.where_literal(" AND ".join(where_literals))
    return query


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_webhook_query(
    properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified Webhook"""
    query = (
        qb.match()
        .node(
            ref_name="webhook",
            labels="webhook",
            properties=properties.get("webhook", {}),
        )
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags", properties=properties.get("tags", {}))
    )
    if set_dict:
        query = query.set(set_dict).with_("*")
    if len(where_literals) > 0:
        query = query.where_literal(" AND ".join(where_literals))
    return query


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_profile_query(
    properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified Profile.

    As for a Flow, scalar technical fields (format, codec, ...) live on a
    flow_metadata node and essence_parameters on its child node, so filters
    match those nodes directly.
    """
    query = (
        qb.match()
        .node(
            ref_name="profile",
            labels="profile",
            properties=properties.get("profile", {}),
        )
        .related_to(label="has_flow_metadata")
        .node(
            ref_name="fm",
            labels="flow_metadata",
            properties=properties.get("flow_metadata", {}),
        )
        .match()
        .node(ref_name="fm")
        .related_to(label="has_essence_parameters")
        .node(
            ref_name="e",
            labels="essence_parameters",
            properties=properties.get("essence_parameters", {}),
        )
        .match()
        .node(ref_name="profile")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags", properties=properties.get("tags", {}))
    )
    if set_dict:
        query = query.set(set_dict).with_("*")
    if len(where_literals) > 0:
        query = query.where_literal(" AND ".join(where_literals))
    return query


@tracer.capture_method(capture_response=False)
# pylint: disable=dangerous-default-value
def generate_match_query(
    record_type: str, properties: dict, set_dict: dict = None, where_literals: list = []
) -> cymple.builder.NodeAvailable:
    """Returns an Open Cypher Match query to return specified record type"""
    match record_type:
        case "source":
            return generate_source_query(properties, set_dict, where_literals)
        case "flow":
            return generate_flow_query(properties, set_dict, where_literals)
        case "delete_request":
            return generate_delete_request_query(properties, set_dict, where_literals)
        case "webhook":
            return generate_webhook_query(properties, set_dict, where_literals)
        case "profile":
            return generate_profile_query(properties, set_dict, where_literals)


@tracer.capture_method(capture_response=False)
def check_delete_source(source_id: str) -> bool:
    """Performs a conditional delete on the specified Source. It is only deleted if it is not referenced by any flow representations. Returns True if delete occurred."""
    query = (
        qb.match()
        .node(ref_name="source", labels="source", properties={"id": source_id})
        .where_literal("NOT exists((source)<-[:represents]-(:flow))")
        .match()
        .node(ref_name="source")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .detach_delete(ref_name="source")
        .return_literal("source.id AS source_id")
        .get()
    )
    query = query.replace(
        "DETACH DELETE source", "DETACH DELETE source DELETE t"
    )  # Limitation in Cymple library, unable to stack DELETE
    results = execute_open_cypher_query(query)
    return len(results["results"]) > 0


@tracer.capture_method(capture_response=False)
def get_flow_source_id(flow_id: str) -> str | None:
    """Get the source_id for the specified Flow"""
    try:
        query = (
            qb.match()
            .node(labels="flow", properties={"id": flow_id})
            .related_to(label="represents")
            .node(ref_name="s", labels="source")
            .return_literal("s.id as source_id")
            .get()
        )
        results = execute_open_cypher_query(query)
        return results["results"][0]["source_id"]
    except IndexError:
        return None


@tracer.capture_method(capture_response=False)
def get_source_collected_by(source_id: str) -> list:
    """Get the collect_by source ids for the specified Source"""
    try:
        query = (
            qb.match()
            .node(labels="source", properties={"id": source_id})
            .related_from(label="represents")
            .node(labels="flow")
            .related_to(label="collected_by")
            .node(labels="flow")
            .related_to(label="represents")
            .node(ref_name="s", labels="source")
            .return_literal("collect(s.id) as source_collected_by")
            .get()
        )
        results = execute_open_cypher_query(query)
        return results["results"][0]["source_collected_by"]
    except IndexError:
        return []


@tracer.capture_method(capture_response=False)
def get_flow_collected_by(flow_id: str) -> list:
    """Get the collect_by flow ids for the specified Flow"""
    try:
        query = (
            qb.match()
            .node(labels="flow", properties={"id": flow_id})
            .related_to(label="collected_by")
            .node(ref_name="f", labels="flow")
            .return_literal("collect(f.id) as flow_collected_by")
            .get()
        )
        results = execute_open_cypher_query(query)
        return results["results"][0]["flow_collected_by"]
    except IndexError:
        return []


@tracer.capture_method(capture_response=False)
def query_node(record_type: str, record_id: str) -> dict:
    """Returns the specified Node from the Neptune Database"""
    try:
        query = (
            generate_match_query(record_type, {record_type: {"id": record_id}})
            .return_literal(constants.RETURN_LITERAL[record_type])
            .get()
        )
        results = execute_open_cypher_query(query)
        deserialised_results = [
            deserialise_neptune_obj(result[record_type])
            for result in results["results"]
        ]
        return deserialised_results[0]
    except IndexError as e:
        raise ValueError("No results returned from the database query.") from e


@tracer.capture_method(capture_response=False)
def check_node_exists(record_type: str, record_id: str) -> bool:
    """Checks whether the specified Node exists in the Neptune Database"""
    query = (
        qb.match()
        .node(ref_name="n", labels=record_type, properties={"id": record_id})
        .return_literal("n.id")
        .get()
    )
    results = execute_open_cypher_query(query)
    return len(results["results"]) > 0


@tracer.capture_method(capture_response=False)
def query_node_tags(record_type: str, record_id: str) -> dict:
    """Returns the TAMS Tags for the specified Node"""
    try:
        query = (
            qb.match()
            .node(labels=record_type, properties={"id": record_id})
            .related_to(label="has_tags")
            .node(ref_name="t", labels="tags")
            .return_literal("t {.*} AS tags")
            .get()
        )
        results = execute_open_cypher_query(query)
        return deserialize_tags_dict(results["results"][0]["tags"])
    except IndexError as e:
        raise ValueError("No results returned from the database query.") from e


@tracer.capture_method(capture_response=False)
def query_node_property(record_type: str, record_id: str, prop_name: str) -> any:
    """Returns the value of the specified Node property"""
    try:
        query = (
            qb.match()
            .node(ref_name="n", labels=record_type, properties={"id": record_id})
            .return_literal(f"n.{opencypher_property_name(prop_name)} AS property")
            .get()
        )
        results = execute_open_cypher_query(query)
        return results["results"][0]["property"]
    except IndexError as e:
        raise ValueError("No results returned from the database query.") from e


@tracer.capture_method(capture_response=False)
def query_flow_collection(flow_id: str) -> list:
    """Returns the flow_collection of the specified Flow"""
    try:
        query = (
            qb.match()
            .node(ref_name="f", labels="flow", properties={"id": flow_id})
            .match_optional()
            .node(ref_name="f")
            .related_from(ref_name="c", label="collected_by")
            .node(ref_name="fc", labels="flow")
            .return_literal("f.id as id, collect(c {.*, id: fc.id}) AS flow_collection")
            .get()
        )
        results = execute_open_cypher_query(query)
        # Items are deserialised individually, bypassing deserialise_neptune_obj's
        # flow_collection branch, so order by the edge `index` and strip it here.
        items = [
            deserialise_neptune_obj(item)
            for item in results["results"][0]["flow_collection"]
        ]
        items.sort(key=lambda item: item.get("index", 0))
        for item in items:
            item.pop("index", None)
        return items
    except IndexError as e:
        raise ValueError("No results returned from the database query.") from e


@tracer.capture_method(capture_response=False)
def build_order_by(
    ref_name: str,
    sort_by: str | None,
    reverse_order: bool,
    datetime_cols: set[str],
    default_col: str = "created",
) -> tuple[list[str], bool]:
    """Build cymple order_by arguments for a sorted, paginated listing.

    Applies the spec default directions (datetime keys newest-first, string keys
    ascending) and flips them when `reverse_order` is set. `id` is always appended
    as a unique secondary sort key so that offset pagination remains deterministic
    when the primary key has ties.

    Records whose sort value is unset (NULL) sort after those with a value by
    default, and before them when `reverse_order` is set (per the spec fallback
    rule). This is achieved with a leading "is NULL" (0/1) term whose direction
    depends only on `reverse_order`, independent of the value direction.

    Within the NULL group the spec falls back to sorting by `id`, which as a
    string key is ascending by default and descending when `reverse_order` is
    set, regardless of the primary key's direction. The same `id` direction
    breaks ties between equal values.

    Returns `(columns, id_ascending)` for `order_by`. Note cymple's `order_by`
    applies the ASC/DESC keyword only to the LAST column, so every column except
    the `id` tie-breaker carries its direction inline and `id` takes the
    returned flag.
    """
    col = sort_by or default_col
    # Datetime keys default newest-first (DESC); string keys default ascending (ASC)
    ascending = col not in datetime_cols
    if reverse_order:
        ascending = not ascending
    direction = "ASC" if ascending else "DESC"
    # 0 for values, 1 for NULLs: ASC puts NULLs last (default), DESC puts them
    # first (reverse_order).
    null_direction = "DESC" if reverse_order else "ASC"
    # NULLs are kept out of every sort key: Neptune does not order them stably,
    # so SKIP/LIMIT pages would repeat and drop records. Unset values all sort as
    # the same constant (every sort column is a string), leaving id to order them.
    is_null = f"{ref_name}.{col} IS NULL"
    return [
        f"CASE WHEN {is_null} THEN 1 ELSE 0 END {null_direction}",
        f"CASE WHEN {is_null} THEN '' ELSE {ref_name}.{col} END {direction}",
        f"{ref_name}.id",
    ], not reverse_order


@tracer.capture_method(capture_response=False)
def collected_by_where_literal(
    collected_by_ids: str | None,
    not_collected_pattern: str,
    collected_by_id_pattern,
) -> str | None:
    """Returns an OpenCypher WHERE literal filtering an entity on its collected_by relationship.

    The raw query string value determines the behaviour:
      - None: no filtering is applied (returns None)
      - "" (empty string): only entities that are not collected by any other entity
      - "id[,id...]": only entities collected by at least one of the given IDs

    not_collected_pattern is an OpenCypher path pattern, anchored on the entity node, used
    inside NOT exists(...) to select uncollected entities. collected_by_id_pattern is a
    callable that, given a single collecting entity ID, returns the OpenCypher path pattern
    used inside exists(...) to test for that specific collecting entity.
    """
    if collected_by_ids is None:
        return None
    if collected_by_ids == "":
        return f"NOT exists({not_collected_pattern})"
    conditions = [
        f"exists({collected_by_id_pattern(collected_by_id)})"
        for collected_by_id in collected_by_ids.split(",")
    ]
    return f"({' OR '.join(conditions)})"


@tracer.capture_method(capture_response=False)
def query_sources(parameters: dict) -> tuple[list, int, int]:
    """Returns a list of the TAMS Sources from the Neptune Database"""
    props, where_literals = parse_api_gw_parameters(
        {
            k: v
            for k, v in parameters.items()
            if k
            in [
                "format",
                "label",
                "tag_values",
                "tag_exists",
            ]
        }
    )
    source_collected_by_literal = collected_by_where_literal(
        parameters.get("collected_by_ids"),
        "(source)<-[:represents]-(:flow)-[:collected_by]->(:flow)",
        lambda collected_by_id: (
            "(source)<-[:represents]-(:flow)-[:collected_by]->(:flow)"
            f'-[:represents]->(:source {{id: "{collected_by_id}"}})'
        ),
    )
    if source_collected_by_literal:
        where_literals.append(source_collected_by_literal)
    page = int(parameters["page"]) if parameters.get("page") else 0
    limit = min(
        (
            parameters["limit"]
            if parameters.get("limit")
            else constants.DEFAULT_PAGE_LIMIT
        ),
        constants.MAX_PAGE_LIMIT,
    )
    order_cols, ascending = build_order_by(
        "source",
        parameters.get("sort_by"),
        parameters.get("reverse_order", False),
        datetime_cols={"created", "updated"},
    )
    query = generate_source_query(
        {
            "source": props["properties"],
        },
        where_literals=where_literals,
    )
    query = (
        query.return_literal(constants.RETURN_LITERAL["source"])
        .order_by(order_cols, ascending=ascending)
        .skip(page)
        .limit(limit)
        .get()
    )
    results = execute_open_cypher_query(query)
    deserialised_results = [
        deserialise_neptune_obj(result["source"]) for result in results["results"]
    ]
    next_page = page + limit if len(deserialised_results) == limit else None
    return deserialised_results, next_page, limit


@tracer.capture_method(capture_response=False)
def query_flows(parameters: dict) -> tuple[list, int, int]:
    """Returns a list of the TAMS Flows from the Neptune Database"""
    props, where_literals = parse_api_gw_parameters(
        {
            k: v
            for k, v in parameters.items()
            if k
            in [
                "format",
                "codec",
                "profile_id",
                "label",
                "tag_values",
                "tag_exists",
                "frame_width",
                "frame_height",
                "init_segments",
                "status",
            ]
        }
    )
    if parameters.get("source_id"):
        props["source_properties"]["id"] = parameters["source_id"]
    flow_collected_by_literal = collected_by_where_literal(
        parameters.get("collected_by_ids"),
        "(flow)-[:collected_by]->(:flow)",
        lambda collected_by_id: (
            f'(flow)-[:collected_by]->(:flow {{id: "{collected_by_id}"}})'
        ),
    )
    if flow_collected_by_literal:
        where_literals.append(flow_collected_by_literal)
    page = int(parameters.get("page") or 0)
    limit = min(
        (
            parameters["limit"]
            if parameters.get("limit")
            else constants.DEFAULT_PAGE_LIMIT
        ),
        constants.MAX_PAGE_LIMIT,
    )
    order_cols, ascending = build_order_by(
        "flow",
        parameters.get("sort_by"),
        parameters.get("reverse_order", False),
        datetime_cols={"created", "metadata_updated"},
    )
    query = generate_flow_query(
        {
            "flow": props["properties"],
            "source": props["source_properties"],
            "essence_parameters": props["essence_properties"],
        },
        where_literals=where_literals,
    )
    query = (
        query.return_literal(constants.RETURN_LITERAL["flow"])
        .order_by(order_cols, ascending=ascending)
        .skip(page)
        .limit(limit)
        .get()
    )
    results = execute_open_cypher_query(query)
    deserialised_results = [
        deserialise_neptune_obj(result["flow"]) for result in results["results"]
    ]
    next_page = page + limit if len(deserialised_results) == limit else None
    return deserialised_results, next_page, limit


@tracer.capture_method(capture_response=False)
def query_delete_requests(parameters: dict) -> tuple[list, int, int]:
    """Returns a list of the TAMS Delete Request from the Neptune Database"""
    page = int(parameters.get("page") or 0)
    limit = min(
        (
            parameters["limit"]
            if parameters.get("limit")
            else constants.DEFAULT_PAGE_LIMIT
        ),
        constants.MAX_PAGE_LIMIT,
    )
    order_cols, ascending = build_order_by(
        "delete_request",
        parameters.get("sort_by"),
        parameters.get("reverse_order", False),
        datetime_cols={"created", "expiry"},
    )
    query = generate_delete_request_query({})
    query = (
        query.return_literal(constants.RETURN_LITERAL["delete_request"])
        .order_by(order_cols, ascending=ascending)
        .skip(page)
        .limit(limit)
        .get()
    )
    results = execute_open_cypher_query(query)
    deserialised_results = [
        deserialise_neptune_obj(result["delete_request"])
        for result in results["results"]
    ]
    next_page = page + limit if len(deserialised_results) == limit else None
    return deserialised_results, next_page, limit


@tracer.capture_method(capture_response=False)
def query_webhooks(parameters: dict) -> tuple[list, int, int]:
    """Returns a list of the TAMS Webhooks from the Neptune Database"""
    props, where_literals = parse_api_gw_parameters(
        {k: parameters[k] for k in parameters.keys() & {"tag_values", "tag_exists"}}
    )
    page = int(parameters.get("page") or 0)
    limit = min(
        (
            parameters["limit"]
            if parameters.get("limit")
            else constants.DEFAULT_PAGE_LIMIT
        ),
        constants.MAX_PAGE_LIMIT,
    )
    order_cols, ascending = build_order_by(
        "webhook",
        None,
        parameters.get("reverse_order", False),
        datetime_cols=set(),
        default_col="url",
    )
    query = generate_webhook_query(
        {
            "webhook": props["properties"],
        },
        where_literals=where_literals,
    )
    query = (
        query.return_literal(constants.RETURN_LITERAL["webhook"])
        .order_by(order_cols, ascending=ascending)
        .skip(page)
        .limit(limit)
        .get()
    )
    results = execute_open_cypher_query(query)
    deserialised_results = [
        deserialise_neptune_obj(result["webhook"]) for result in results["results"]
    ]
    next_page = page + limit if len(deserialised_results) == limit else None
    return deserialised_results, next_page, limit


@tracer.capture_method(capture_response=False)
def query_profiles(parameters: dict) -> tuple[list, int, int]:
    """Returns a list of the TAMS Profiles from the Neptune Database.

    format and codec match the flow_metadata node's properties; label matches the
    Profile node's own property -- splitting the filters across nodes as
    generate_flow_query does for flow vs essence filters.
    """
    flow_metadata_props = {
        k: parameters[k] for k in ("format", "codec") if parameters.get(k)
    }
    profile_props = {"label": parameters["label"]} if parameters.get("label") else {}
    page = int(parameters.get("page") or 0)
    limit = min(
        (
            parameters["limit"]
            if parameters.get("limit")
            else constants.DEFAULT_PAGE_LIMIT
        ),
        constants.MAX_PAGE_LIMIT,
    )
    order_cols, ascending = build_order_by(
        "profile",
        None,
        parameters.get("reverse_order", False),
        datetime_cols=set(),
        default_col="label",
    )
    query = generate_profile_query(
        {"profile": profile_props, "flow_metadata": flow_metadata_props}
    )
    query = (
        query.return_literal(constants.RETURN_LITERAL["profile"])
        .order_by(order_cols, ascending=ascending)
        .skip(page)
        .limit(limit)
        .get()
    )
    results = execute_open_cypher_query(query)
    deserialised_results = [
        deserialise_neptune_obj(result["profile"]) for result in results["results"]
    ]
    next_page = page + limit if len(deserialised_results) == limit else None
    return deserialised_results, next_page, limit


@tracer.capture_method(capture_response=False)
def merge_source(source_dict: dict) -> None:
    """Perform an OpenCypher Merge operation on the supplied TAMS Source record"""
    tags = source_dict.get("tags", {})
    query = (
        qb.merge()
        .node(
            ref_name="s",
            labels="source",
            properties={"id": source_dict["id"]},
        )
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .set(serialise_neptune_obj(filter_dict(source_dict, {"id", "tags"}), "s."))
    )
    # Add Set for Source Tags
    if tags:
        query = query.set(serialise_tags_dict(tags, "t."))
    execute_open_cypher_query(query.get())


@tracer.capture_method(capture_response=False)
def merge_flow(flow_dict: dict, existing_dict: dict) -> dict:
    """Perform an OpenCypher Merge operation on the supplied TAMS Flow record"""
    # Extract properties required for other node types
    tags = flow_dict.get("tags", {})
    essence_parameters = flow_dict.get("essence_parameters", {})
    flow_collection = flow_dict.get("flow_collection", [])
    flow_properties = filter_dict(
        flow_dict,
        {"id", "source_id", "tags", "essence_parameters", "flow_collection"},
    )
    if existing_dict:
        existing_flow_collection = existing_dict.get("flow_collection", [])
        # Delete a changed flow collection so the merge sets it correctly.
        # flow_collection is ordered, so a pure reorder counts as a change.
        if existing_flow_collection and DeepDiff(
            flow_collection, existing_flow_collection, ignore_order=False
        ):
            set_flow_collection(flow_dict["id"], "temp", [], update_metadata=False)
        null_tags = {
            k: None for k in existing_dict.get("tags", {}).keys() - tags.keys()
        }
        null_essence_parameters = {
            k: None
            for k in existing_dict.get("essence_parameters", {}).keys()
            - essence_parameters.keys()
        }
        null_properties = {
            k: get_default_value(existing_dict[k])
            for k in (
                existing_dict.keys()
                - {
                    "id",
                    "source_id",
                    "tags",
                    "essence_parameters",
                    "flow_collection",
                    "created_by",
                    "updated_by",
                }
            )
            - flow_properties.keys()
        }
        tags = tags | null_tags
        essence_parameters = essence_parameters | null_essence_parameters
        flow_properties = flow_properties | null_properties
    # Build Merge queries
    query = (
        qb.match()
        .node(ref_name="s", labels="source", properties={"id": flow_dict["source_id"]})
        .merge()
        .node(ref_name="f", labels="flow", properties={"id": flow_dict["id"]})
        .merge()
        .node(ref_name="f")
        .related_to(label="represents")
        .node(ref_name="s")
        .merge()
        .node(ref_name="f")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .merge()
        .node(ref_name="f")
        .related_to(label="has_essence_parameters")
        .node(ref_name="ep", labels="essence_parameters")
        .set(serialise_neptune_obj(flow_properties, "f."))
    )
    # Add Set for Flow Tags
    if tags:
        query = query.set(serialise_tags_dict(tags, "t."))
    # Add Set for Flow Essence Parameters
    if essence_parameters:
        query = query.set(serialise_neptune_obj(essence_parameters, "ep."))
    # Add flow collection queries as needed
    query_collection = generate_flow_collection_query(flow_collection)
    if query_collection:
        query = query + query_collection
    execute_open_cypher_query(query.get())
    # Check if source was updated
    if (
        existing_dict.get("source_id")
        and flow_dict["source_id"] != existing_dict["source_id"]
    ):
        # Resolve the old source's collected-by resources before the represents
        # edge (and possibly the source) is removed, so a sources/deleted event
        # keeps the resources webhook collection filters match on.
        old_source_resources = enhance_resources(
            [f"tams:source:{existing_dict['source_id']}"]
        )
        # Delete the old represents edge
        query_delete = (
            qb.match()
            .node(labels="flow", properties={"id": existing_dict["id"]})
            .related_to(ref_name="r", label="represents")
            .node(labels="source", properties={"id": existing_dict["source_id"]})
            .delete(ref_name="r")
            .get()
        )
        execute_open_cypher_query(query_delete)
        # Delete source if no longer referenced by any other flows
        if check_delete_source(existing_dict["source_id"]):
            publish_event(
                "sources/deleted",
                {"source_id": existing_dict["source_id"]},
                old_source_resources,
            )
    # Too complex to try and get OpenCypher to return the object in the same query so calling the DB to get it separately
    return query_node("flow", flow_dict["id"])


@tracer.capture_method(capture_response=False)
def merge_delete_request(delete_request_dict: dict) -> None:
    """Perform an OpenCypher Merge operation on the supplied TAMS Delete Request record"""
    error = delete_request_dict.get("error", {})
    query = (
        qb.merge()
        .node(
            ref_name="d",
            labels="delete_request",
            properties={"id": delete_request_dict["id"]},
        )
        .related_to(label="has_error")
        .node(ref_name="e", labels="error")
        .set(
            serialise_neptune_obj(
                # segments_deleted_resources and the accepted time are internal
                # transport carried on the SQS message (see sqs_delete_requests)
                # and MUST NOT be persisted onto the spec-defined Delete Request
                # record.
                filter_dict(
                    delete_request_dict,
                    {
                        "id",
                        "error",
                        "segments_deleted_resources",
                        constants.DELETE_REQUEST_ACCEPTED_AT,
                    },
                ),
                "d.",
            )
        )
    )
    # Add Set for Error
    if error:
        query = query.set(serialise_neptune_obj(error, "e."))
    execute_open_cypher_query(query.get())


@tracer.capture_method(capture_response=False)
def merge_webhook(webhook_dict: dict, existing_dict: dict) -> None:
    """Perform an OpenCypher Merge operation on the supplied TAMS Webhook record"""
    tags = webhook_dict.get("tags", {})
    webhook_properties = filter_dict(
        webhook_dict,
        {"id", "tags"},
    )
    if existing_dict:
        null_tags = {
            k: None for k in existing_dict.get("tags", {}).keys() - tags.keys()
        }
        null_properties = {
            k: get_default_value(existing_dict[k])
            for k in (
                existing_dict.keys()
                - {
                    "id",
                    "tags",
                }
            )
            - webhook_properties.keys()
        }
        tags = tags | null_tags
        webhook_properties = webhook_properties | null_properties
    query = (
        qb.merge()
        .node(
            ref_name="webhook",
            labels="webhook",
            properties={"id": webhook_dict["id"]},
        )
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .set(serialise_neptune_obj(webhook_properties, "webhook."))
    )
    # Add Set for Webhook Tags
    if tags:
        query = query.set(serialise_tags_dict(tags, "t."))
    query = query.return_literal(constants.RETURN_LITERAL["webhook"])
    results = execute_open_cypher_query(query.get())
    deserialised_results = [
        deserialise_neptune_obj(result["webhook"]) for result in results["results"]
    ]
    return deserialised_results[0]


@tracer.capture_method(capture_response=False)
def merge_profile(profile_dict: dict) -> dict:
    """Create a TAMS Profile in the Neptune Database.

    Profiles are immutable, so this only creates; callers must reject recreating
    an existing Profile. Technical metadata is stored as for a Flow: a
    flow_metadata node with an essence_parameters child node.
    """
    tags = profile_dict.get("tags", {})
    flow_metadata = profile_dict.get("flow_metadata") or {}
    essence_parameters = flow_metadata.get("essence_parameters", {})
    profile_properties = filter_dict(profile_dict, {"id", "tags", "flow_metadata"})
    flow_metadata_properties = filter_dict(flow_metadata, {"essence_parameters"})
    query = (
        qb.merge()
        .node(
            ref_name="profile",
            labels="profile",
            properties={"id": profile_dict["id"]},
        )
        .merge()
        .node(ref_name="profile")
        .related_to(label="has_flow_metadata")
        .node(ref_name="fm", labels="flow_metadata")
        .merge()
        .node(ref_name="fm")
        .related_to(label="has_essence_parameters")
        .node(ref_name="e", labels="essence_parameters")
        .merge()
        .node(ref_name="profile")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .set(serialise_neptune_obj(profile_properties, "profile."))
    )
    query = query.set(serialise_neptune_obj(flow_metadata_properties, "fm."))
    if essence_parameters:
        query = query.set(serialise_neptune_obj(essence_parameters, "e."))
    if tags:
        query = query.set(serialise_tags_dict(tags, "t."))
    query = query.return_literal(constants.RETURN_LITERAL["profile"])
    results = execute_open_cypher_query(query.get())
    return [
        deserialise_neptune_obj(result["profile"]) for result in results["results"]
    ][0]


@tracer.capture_method(capture_response=False)
def delete_flow(flow_id: str) -> str | None:
    """Deletes the specified Flow from the Neptune Database"""
    try:
        query = (
            qb.match()
            .node(ref_name="flow", labels="flow", properties={"id": flow_id})
            .related_to(label="represents")
            .node(ref_name="s", labels="source")
            .match()
            .node(ref_name="flow")
            .related_to(label="has_tags")
            .node(ref_name="t", labels="tags")
            .match()
            .node(ref_name="flow")
            .related_to(label="has_essence_parameters")
            .node(ref_name="e", labels="essence_parameters")
            .detach_delete(ref_name="flow")
            .return_literal("s.id AS source_id")
            .get()
        )
        query = query.replace(
            "DETACH DELETE flow", "DETACH DELETE flow DELETE t DELETE e"
        )  # Limitation in Cymple library, unable to stack DELETE
        results = execute_open_cypher_query(query)
        return results["results"][0]["source_id"]
    except IndexError:
        return None


@tracer.capture_method(capture_response=False)
def delete_webhook(webhook_id: str) -> None:
    """Deletes the specified Webhook from the Neptune Database"""
    query = (
        qb.match()
        .node(ref_name="webhook", labels="webhook", properties={"id": webhook_id})
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .detach_delete(ref_name="webhook")
        .get()
    )
    query = query.replace(
        "DETACH DELETE webhook", "DETACH DELETE webhook DELETE t"
    )  # Limitation in Cymple library, unable to stack DELETE
    execute_open_cypher_query(query)


@tracer.capture_method(capture_response=False)
def check_profile_in_use(profile_id: str) -> bool:
    """Checks whether any Flow references the specified Profile in its profile_id"""
    query = (
        qb.match()
        .node(ref_name="f", labels="flow", properties={"profile_id": profile_id})
        .return_literal("f.id")
        .limit(1)
        .get()
    )
    results = execute_open_cypher_query(query)
    return len(results["results"]) > 0


@tracer.capture_method(capture_response=False)
def delete_profile(profile_id: str) -> None:
    """Deletes the specified Profile, with its flow_metadata, essence_parameters
    and tags nodes, from the Neptune Database"""
    query = (
        qb.match()
        .node(ref_name="profile", labels="profile", properties={"id": profile_id})
        .related_to(label="has_flow_metadata")
        .node(ref_name="fm", labels="flow_metadata")
        .related_to(label="has_essence_parameters")
        .node(ref_name="e", labels="essence_parameters")
        .match()
        .node(ref_name="profile")
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .detach_delete(ref_name="profile")
        .get()
    )
    # fm is still linked to e once profile is gone, so it needs DETACH too
    query = query.replace(
        "DETACH DELETE profile",
        "DETACH DELETE profile DETACH DELETE fm DELETE e DELETE t",
    )  # Limitation in Cymple library, unable to stack DELETE
    execute_open_cypher_query(query)


@tracer.capture_method(capture_response=False)
def set_node_property_base(record_type: str, record_id: str, props: dict) -> dict:
    """Performs an OpenCypher Set operation on the specified Node and properties"""
    try:
        query = (
            generate_match_query(
                record_type,
                {record_type: {"id": record_id}},
                set_dict=props,
            )
            .return_literal(constants.RETURN_LITERAL[record_type])
            .get()
        )
        results = execute_open_cypher_query(query)
        deserialised_results = [
            deserialise_neptune_obj(result[record_type])
            for result in results["results"]
        ]
        return deserialised_results[0]
    except IndexError as e:
        raise ValueError("No results returned from the database query.") from e


@tracer.capture_method(capture_response=False)
def set_node_property(
    record_type: str, record_id: str, username: str, props: dict
) -> dict:
    """Performs an OpenCypher Set operation on the specified Node and properties with the addition of updated and updated_by properties"""
    meta_props = {
        **props,
        f"{record_type}.{'metadata_' if record_type == 'flow' else ''}updated": datetime.now()
        .astimezone(timezone.utc)
        .strftime(constants.DATETIME_FORMAT),
        f"{record_type}.updated_by": username,
    }
    # Every Flow child endpoint changes Flow metadata, so it gets a new version
    if record_type == "flow":
        meta_props["flow.metadata_version"] = new_metadata_version()
    return set_node_property_base(record_type, record_id, meta_props)


@tracer.capture_method(capture_response=False)
def set_flow_collection(
    flow_id: str, username: str, flow_collection: list, update_metadata: bool = True
) -> dict:
    """Set the specified flow to have the specified flow_collection and set flow
    metadata_updated, metadata_version and updated_by properties.

    update_metadata=False only replaces the collection, for callers (merge_flow)
    that set the Flow's metadata properties themselves.
    """
    metadata_props = (
        {
            "metadata_updated": datetime.now()
            .astimezone(timezone.utc)
            .strftime(constants.DATETIME_FORMAT),
            "metadata_version": new_metadata_version(),
            "updated_by": username,
        }
        if update_metadata
        else {}
    )
    # Create initial query that deletes all collect_by edges for this flow
    query = (
        qb.match()
        .node(ref_name="f", labels="flow", properties={"id": flow_id})
        .match_optional()
        .node(ref_name="f")
        .related_from(ref_name="c", label="collected_by")
        .node(labels="flow")
        .delete(ref_name="c")
    )
    # Create the base set query
    set_dict = {f"f.{k}": v for k, v in metadata_props.items()}
    query_collection = generate_flow_collection_query(flow_collection, set_dict)
    if query_collection:
        query = query + query_collection
    elif set_dict:
        # Emptying the collection has no edge SET to carry the metadata, so set
        # it in the same query to keep it atomic with the edge delete
        query = query + qb.with_("f").set(set_dict)
    execute_open_cypher_query(query.get())
    # Too complex to try and get OpenCypher to return the object in the same query so calling the DB to get it separately
    return query_node("flow", flow_id)


@tracer.capture_method(capture_response=False)
def flow_event_resources(flow: dict) -> list:
    """Event resources for a Flow record read in the same query as the write.

    The Flow's collected_by comes from the record itself rather than a second
    lookup, so the resources route the event by the same state its body shows.
    """
    return [
        f"tams:flow:{flow['id']}",
        f"tams:source:{flow['source_id']}",
        *{f"tams:flow-collected-by:{c_id}" for c_id in flow.get("collected_by", [])},
        *{
            f"tams:source-collected-by:{s_id}"
            for s_id in get_source_collected_by(flow["source_id"])
        },
    ]


@tracer.capture_method(capture_response=False)
def update_flow_segments_updated(flow_id: str) -> list | None:
    """Update the segments_updated field on the specified Flow.

    Returns the resources of the flows/updated event so callers can publish
    related events for the same Flow without resolving them again, or None if
    the Flow does not exist.
    """
    try:
        item_dict = set_node_property_base(
            "flow",
            flow_id,
            {
                "flow.segments_updated": datetime.now()
                .astimezone(timezone.utc)
                .strftime(constants.DATETIME_FORMAT)
            },
        )
        resources = flow_event_resources(item_dict)
        publish_event("flows/updated", {"flow": item_dict}, resources)
        return resources
    except ValueError:
        # The set_node_property_base function will throw an exception
        # if specified flow does not exist. When setting the segments_updated
        # field in the database don't need to worry if the flow does not exist.
        return None


@tracer.capture_method(capture_response=False)
def enhance_resources(resources) -> list:
    """Publishes the supplied events to an EventBridge EventBus"""
    if all(not r.startswith("tams:source:") for r in resources) and any(
        r.startswith("tams:flow:") for r in resources
    ):
        flow_id = next(
            r[len("tams:flow:") :] for r in resources if r.startswith("tams:flow:")
        )
        source_id = get_flow_source_id(flow_id)
        if source_id:
            resources.append(f"tams:source:{source_id}")
    if all(not r.startswith("tams:source-collected-by:") for r in resources) and any(
        r.startswith("tams:source:") for r in resources
    ):
        source_id = next(
            r[len("tams:source:") :] for r in resources if r.startswith("tams:source:")
        )
        resources.extend(
            set(
                f"tams:source-collected-by:{s_id}"
                for s_id in get_source_collected_by(source_id)
            )
        )
    if all(not r.startswith("tams:flow-collected-by:") for r in resources) and any(
        r.startswith("tams:flow:") for r in resources
    ):
        flow_id = next(
            r[len("tams:flow:") :] for r in resources if r.startswith("tams:flow:")
        )
        resources.extend(
            set(
                f"tams:flow-collected-by:{s_id}"
                for s_id in get_flow_collected_by(flow_id)
            )
        )
    return resources


@tracer.capture_method(capture_response=False)
def validate_flow_collection(flow_id: str, flow_collection: Flowcollection):
    """Checks whether the supplied Flow Collection is valid"""
    if not flow_collection:
        return True
    for collection in flow_collection.root:
        if flow_id == collection.id.root or not check_node_exists(
            "flow", collection.id.root
        ):
            return False
    return True


@tracer.capture_method(capture_response=False)
def merge_source_flow(flow_dict: dict, existing_dict: dict) -> dict:
    """Perform an OpenCypher Merge operation on the supplied TAMS Source/Flow record"""
    # Check if supplied source already exists, create if not. Raise error if format does not match
    try:
        existing_source = query_node("source", flow_dict["source_id"])
        if existing_source.get("format") != flow_dict.get("format"):
            raise BadRequestError(
                "Bad request. The format of the flow must match the specified source."
            )  # 400
    except ValueError:
        source: Source = Source(**flow_dict)
        source.id.root = flow_dict["source_id"]
        source_dict = model_dump(source)
        merge_source(source_dict)
        publish_event(
            "sources/created",
            {"source": source_dict},
            enhance_resources([f"tams:source:{source_dict['id']}"]),
        )
    # Create Flow
    return merge_flow(flow_dict, existing_dict)


@tracer.capture_method(capture_response=False)
def generate_flow_collection_query(
    flow_collection: list, set_dict: dict | None = None
) -> cymple.builder.SetAvailable | None:
    """Returns a QueryBuilder that creates the specified flow collection."""
    if not set_dict:
        set_dict = {}
    if not flow_collection:
        return None
    query = qb.with_("f")
    # process the supplied flow_collection into numbered records
    ref_names = []
    for n, collection in enumerate(flow_collection):
        collection_properties = filter_dict(collection, {"id"})
        # Persist list position on the collected_by edge so the ordered
        # flow_collection (and the derived source_collection) can be restored on
        # read; deserialise_neptune_obj sorts by it and strips it.
        collection_properties["index"] = n
        ref_names.append((f"f{n}", f"c{n}", collection["id"], collection_properties))
    # Add the match queries for each flow_collection record
    for f_ref, _, f_id, _ in ref_names:
        query = query.match().node(
            ref_name=f_ref, labels="flow", properties={"id": f_id}
        )
    # Add the merge queries to create the collected_by edges for each flow_collection record
    for f_ref, c_ref, _, _ in ref_names:
        query = (
            query.merge()
            .node(ref_name="f")
            .related_from(ref_name=c_ref, label="collected_by")
            .node(ref_name=f_ref)
        )
    # Build the dict of set operations to carry out. dict/list values (e.g.
    # container_mapping) are serialised with the SERIALISE_ prefix so that
    # deserialise_neptune_obj can reverse them on read.
    for _, c_ref, _, props in ref_names:
        set_dict.update(serialise_neptune_obj(props, f"{c_ref}."))
    return query.set(set_dict)


@tracer.capture_method(capture_response=False)
def get_matching_webhooks(event: EventBridgeEvent) -> list[Webhookfull]:
    """Returns webhooks that match the event's detail type and resources"""
    attribute_mappings = {
        "flow": "flow_ids",
        "source": "source_ids",
        "flow-collected-by": "flow_collected_by_ids",
        "source-collected-by": "source_collected_by_ids",
    }
    expressions = defaultdict(list)
    for resource in event.resources:
        _, resource_type, resource_id = resource.split(":")
        expressions[attribute_mappings[resource_type]].append(resource_id)
    where_literals = [
        r'webhook.status IN ["created", "started"]',
        rf'webhook.{constants.SERIALISE_PREFIX}events CONTAINS "\"{event.detail_type}\""',
    ]
    for attr, id_list in expressions.items():
        resource_conditions = [f"webhook.{constants.SERIALISE_PREFIX}{attr} IS NULL"]
        for resource_id in id_list:
            resource_conditions.append(
                rf'webhook.{constants.SERIALISE_PREFIX}{attr} CONTAINS "\"{resource_id}\""'
            )
        # An empty collected_by filter means "only resources collected by nothing",
        # so it must not match here. No condition is needed for that: "[]" is
        # neither NULL nor CONTAINS any id, so it already fails this group.
        where_literals.append(f"({' OR '.join(resource_conditions)})")
    # Exclude webhooks whose collected_by filter cannot match an event carrying no
    # collected_by resources. An absent filter (NULL) means "no filter" and an
    # empty list means "only resources collected by nothing" -- per spec 8.2 both
    # match here. They stay distinguishable because serialise_neptune_obj stores
    # an empty list as the text "[]" rather than collapsing it to NULL.
    for attr in ["flow_collected_by_ids", "source_collected_by_ids"]:
        if attr not in expressions:
            prop_name = f"webhook.{constants.SERIALISE_PREFIX}{attr}"
            where_literals.append(f'({prop_name} IS NULL OR {prop_name} = "[]")')
    query = generate_webhook_query(
        {
            "webhook": {},
        },
        where_literals=where_literals,
    )
    query = query.return_literal(constants.RETURN_LITERAL["webhook"]).get()
    results = execute_open_cypher_query(query)
    return [
        Webhookfull(**deserialise_neptune_obj(result["webhook"]))
        for result in results["results"]
    ]


@tracer.capture_method(capture_response=False)
def query_object_flows(flow_ids: list[str], parameters: dict) -> list:
    """Returns a list of filtered TAMS Flows from the Neptune Database, used by the Objects endpoint"""
    _, where_literals = parse_api_gw_parameters(
        {k: parameters[k] for k in parameters.keys() & {"tag_values", "tag_exists"}}
    )
    query = (
        qb.match()
        .node(
            ref_name="flow",
            labels="flow",
        )
        .related_to(label="has_tags")
        .node(ref_name="t", labels="tags")
        .where_literal(
            " AND ".join([f"flow.id in {json.dumps(flow_ids)}", *where_literals])
        )
        .return_literal("flow.id as flow_id")
        .get()
    )
    results = execute_open_cypher_query(query)
    return [result["flow_id"] for result in results["results"]]
