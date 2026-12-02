import json
import os
import time
from collections import defaultdict
from itertools import batched

import boto3
import constants
from aws_lambda_powertools import Logger, Metrics, Tracer
from aws_lambda_powertools.utilities.batch import (
    BatchProcessor,
    EventType,
    process_partial_response,
)
from aws_lambda_powertools.utilities.data_classes.sqs_event import SQSEvent, SQSRecord
from aws_lambda_powertools.utilities.typing import LambdaContext
from botocore.exceptions import ClientError
from dynamodb import (
    delete_flow_storage_record,
    get_default_storage_backend,
    get_storage_backend,
    query_segments_by_init_object_id,
    query_segments_by_object_id,
    storage_table,
)
from utils import put_message

tracer = Tracer()
logger = Logger()
metrics = Metrics()
batch_processor = BatchProcessor(event_type=EventType.SQS)

s3 = boto3.client("s3")
default_storage_backend = get_default_storage_backend()
cleanup_queue = os.environ["S3_QUEUE_URL"]


@tracer.capture_method(capture_response=False)
def delete_objects_batch(storage_backend, keys):
    # Delete orphan objects from S3
    for delete_batch in batched(keys, 1000):
        s3.delete_objects(
            Bucket=storage_backend["bucket_name"],
            Delete={"Objects": delete_batch},
        )
        for delete_item in delete_batch:
            delete_flow_storage_record(delete_item["Key"], storage_backend["id"])


@tracer.capture_method(capture_response=False)
def delete_objects_by_storage_id(delete_objects: dict) -> None:
    """Deletes the listed objects from each Storage Backend's bucket"""
    for storage_id, keys in delete_objects.items():
        if storage_id == default_storage_backend["id"]:
            delete_objects_batch(default_storage_backend, keys)
        else:
            storage_backend = get_storage_backend(storage_id)
            delete_objects_batch(storage_backend, keys)


@tracer.capture_method(capture_response=False)
def find_references(object_id: str) -> tuple[list, list]:
    """Returns the segments using the Object as media and as an init Object"""
    media_items, _, _ = query_segments_by_object_id(
        object_id, projection="storage_ids", fetch_all=True
    )
    init_items, _, _ = query_segments_by_init_object_id(
        object_id, projection="init_storage_ids", fetch_all=True
    )
    return media_items, init_items


@tracer.capture_method(capture_response=False)
def mark_deleting(object_id: str) -> bool:
    """Marks the Object's storage row for deletion, so segment registration will
    not reuse it. Returns False if the row is gone or is a live allocation.

    A row that is already marked keeps its original time and still returns
    True, so a retried or duplicate message always queues a re-check.
    """
    try:
        storage_table.update_item(
            Key={"id": object_id},
            UpdateExpression="SET #deleting = if_not_exists(#deleting, :now)",
            ConditionExpression="attribute_exists(#id) AND attribute_not_exists(expire_at)",
            ExpressionAttributeNames={
                "#id": "id",
                "#deleting": constants.OBJECT_DELETING,
            },
            ExpressionAttributeValues={":now": time.time_ns()},
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise
    return True


@tracer.capture_method(capture_response=False)
def clear_deleting(object_id: str) -> None:
    """Removes the deletion mark from an Object that is still in use"""
    try:
        storage_table.update_item(
            Key={"id": object_id},
            UpdateExpression="REMOVE #deleting",
            ConditionExpression="attribute_exists(#id)",
            ExpressionAttributeNames={
                "#id": "id",
                "#deleting": constants.OBJECT_DELETING,
            },
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


@tracer.capture_method(capture_response=False)
def recheck_objects(objects: list) -> None:
    """Deletes Objects marked for deletion that are still unused.

    Runs OBJECT_CLEANUP_RECHECK_DELAY_SECS after they were marked. A segment
    that reused an Object just before the mark was set is visible in the
    object-id indexes by now, so the Object is kept and the mark cleared.
    """
    delete_objects = defaultdict(list)
    for object_id, storage_ids in objects:
        storage_item = storage_table.get_item(Key={"id": object_id}).get("Item")
        if not storage_item or constants.OBJECT_DELETING not in storage_item:
            # Already deleted or kept by another re-check
            continue
        media_items, init_items = find_references(object_id)
        if media_items or init_items:
            clear_deleting(object_id)
            continue
        for storage_id in storage_ids:
            delete_objects[storage_id].append({"Key": object_id})
    delete_objects_by_storage_id(delete_objects)


@tracer.capture_method(capture_response=False)
def record_handler(record: SQSRecord) -> None:
    """Processes a single SQS record"""
    body = json.loads(record.body)
    if isinstance(body, dict) and body.get("recheck"):
        recheck_objects(body["objects"])
        return
    delete_objects = defaultdict(list)
    recheck = []
    # Check if object_id of each deleted segment is still in use
    for object_id, storage_ids in body:
        # Handle SQS message storage_ids: missing -> default, empty -> skip
        if storage_ids is None:
            storage_ids = [default_storage_backend["id"]]
        elif len(storage_ids) == 0:
            # Empty list means no S3 cleanup needed, just flow storage record
            delete_flow_storage_record(object_id)

        # A record with expire_at is a live allocation awaiting upload (e.g. the
        # object_id was re-requested after a TTL expiry), so leave it alone.
        storage_item = storage_table.get_item(Key={"id": object_id}).get("Item")
        if storage_item and storage_item.get("expire_at") is not None:
            continue

        # An object may be referenced as a media object (object_id) or as an
        # init object (init_object_id). Both keep the object alive, so check
        # both indexes before deleting anything from S3.
        media_items, init_items = find_references(object_id)

        # If nothing references this object as media or init, delete for all
        # storage_ids. A segment could reuse it at any moment, so mark it and
        # delete only after a delayed re-check (see recheck_objects). Without
        # a storage record it cannot be reused, so delete it straight away.
        if len(media_items) == 0 and len(init_items) == 0:
            if storage_item is None:
                for storage_id in storage_ids:
                    delete_objects[storage_id].append({"Key": object_id})
            elif mark_deleting(object_id):
                recheck.append([object_id, storage_ids])
        else:
            # Collect all unique storage_ids still referencing this object
            ddb_storage_ids = set()
            # Handle DynamoDB storage_ids: missing -> default, empty -> empty
            for item in media_items:
                item_storage_ids = item.get("storage_ids")
                if item_storage_ids is None:
                    ddb_storage_ids.add(default_storage_backend["id"])
                else:
                    ddb_storage_ids.update(item_storage_ids)
            for item in init_items:
                item_storage_ids = item.get("init_storage_ids")
                if item_storage_ids is None:
                    ddb_storage_ids.add(default_storage_backend["id"])
                else:
                    ddb_storage_ids.update(item_storage_ids)

            # Only delete storage_ids not found in DDB
            for storage_id in storage_ids:
                if storage_id not in ddb_storage_ids:
                    delete_objects[storage_id].append({"Key": object_id})

    delete_objects_by_storage_id(delete_objects)
    if recheck:
        put_message(
            cleanup_queue,
            {"recheck": True, "objects": recheck},
            delay_seconds=constants.OBJECT_CLEANUP_RECHECK_DELAY_SECS,
        )


@logger.inject_lambda_context(log_event=True)
@tracer.capture_lambda_handler(capture_response=False)
@metrics.log_metrics(capture_cold_start_metric=True)
# pylint: disable=unused-argument
def lambda_handler(event: SQSEvent, context: LambdaContext) -> dict:
    return process_partial_response(
        event=event,
        record_handler=record_handler,
        processor=batch_processor,
        context=context,
    )
