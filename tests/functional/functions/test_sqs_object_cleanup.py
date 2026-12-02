import json
import time
import uuid

import pytest

# pylint: disable=no-name-in-module
from conftest import DEFAULT_STORAGE_ID

pytestmark = [
    pytest.mark.functional,
]

############
# FIXTURES #
############


@pytest.fixture(scope="module")
def sqs_object_cleanup():
    """
    Import sqs_object_cleanup Lambda handler after moto is active.

    Returns:
        module: The sqs_object_cleanup Lambda handler module
    """
    # pylint: disable=import-outside-toplevel
    from sqs_object_cleanup import app

    return app


@pytest.fixture
def sqs_event_factory():
    """
    Factory fixture to create SQS events carrying [[object_id, storage_ids]] bodies,
    the format produced by the expired storage record pipe.

    Returns:
        function: A factory function that creates SQS event dictionaries
    """

    def _create_event(object_id, storage_ids):
        return {
            "Records": [
                {
                    "messageId": str(uuid.uuid4()),
                    "receiptHandle": "receipt-handle",
                    "body": json.dumps([[object_id, storage_ids]]),
                    "attributes": {},
                    "messageAttributes": {},
                    "md5OfBody": "",
                    "eventSource": "aws:sqs",
                    "eventSourceARN": "arn:aws:sqs:eu-west-1:123456789012:cleanup",
                    "awsRegion": "eu-west-1",
                }
            ]
        }

    return _create_event


def object_exists(s3_bucket, object_id):
    return any(obj.key == object_id for obj in s3_bucket.objects.all())


#########
# TESTS #
#########


# pylint: disable=redefined-outer-name
def test_expired_unregistered_object_is_deleted(
    sqs_object_cleanup, sqs_event_factory, lambda_context, s3_bucket, storage_table
):
    """An uploaded object whose storage record has TTL-expired and is not
    referenced by any segment is deleted from S3."""
    object_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"orphan")

    response = sqs_object_cleanup.lambda_handler(
        sqs_event_factory(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert not object_exists(s3_bucket, object_id)
    assert "Item" not in storage_table.get_item(Key={"id": object_id})


def test_reallocated_object_is_not_deleted(
    sqs_object_cleanup, sqs_event_factory, lambda_context, s3_bucket, storage_table
):
    """An object_id re-requested via the storage endpoint after its previous
    record expired has a live allocation (expire_at set) and is left alone."""
    object_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"in-flight")
    storage_table.put_item(
        Item={
            "id": object_id,
            "flow_id": str(uuid.uuid4()),
            "expire_at": int(time.time()) + 3600,
            "storage_id": DEFAULT_STORAGE_ID,
        }
    )

    response = sqs_object_cleanup.lambda_handler(
        sqs_event_factory(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert object_exists(s3_bucket, object_id)
    assert "Item" in storage_table.get_item(Key={"id": object_id})
    s3_bucket.delete_objects(Delete={"Objects": [{"Key": object_id}]})
    storage_table.delete_item(Key={"id": object_id})


def test_referenced_object_is_not_deleted(
    sqs_object_cleanup, sqs_event_factory, lambda_context, s3_bucket, segments_table
):
    """An object still referenced by a segment is not deleted from S3."""
    object_id = str(uuid.uuid4())
    flow_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"in-use")
    segments_table.put_item(
        Item={
            "flow_id": flow_id,
            "timerange_end": 999,
            "object_id": object_id,
            "storage_ids": [DEFAULT_STORAGE_ID],
        }
    )

    response = sqs_object_cleanup.lambda_handler(
        sqs_event_factory(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert object_exists(s3_bucket, object_id)
    s3_bucket.delete_objects(Delete={"Objects": [{"Key": object_id}]})
    segments_table.delete_item(Key={"flow_id": flow_id, "timerange_end": 999})


def recheck_event(object_id, storage_ids):
    """An SQS event carrying the delayed re-check message for one Object."""
    return {
        "Records": [
            {
                "messageId": str(uuid.uuid4()),
                "receiptHandle": "receipt-handle",
                "body": json.dumps(
                    {"recheck": True, "objects": [[object_id, storage_ids]]}
                ),
                "attributes": {},
                "messageAttributes": {},
                "md5OfBody": "",
                "eventSource": "aws:sqs",
                "eventSourceARN": "arn:aws:sqs:eu-west-1:123456789012:cleanup",
                "awsRegion": "eu-west-1",
            }
        ]
    }


# pylint: disable=redefined-outer-name
def test_unused_object_is_marked_and_rechecked_before_deletion(
    sqs_object_cleanup,
    sqs_event_factory,
    lambda_context,
    s3_bucket,
    storage_table,
    monkeypatch,
):
    """An unused object with a storage record is not deleted straight away. It
    is marked for deletion, so it cannot be reused, and a delayed re-check is
    queued."""
    # pylint: disable=import-outside-toplevel
    import constants

    object_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"unused")
    storage_table.put_item(
        Item={
            "id": object_id,
            "flow_id": str(uuid.uuid4()),
            "storage_id": DEFAULT_STORAGE_ID,
        }
    )
    queued = []
    monkeypatch.setattr(
        sqs_object_cleanup,
        "put_message",
        lambda queue, item, delay_seconds=0: queued.append((item, delay_seconds)),
    )

    response = sqs_object_cleanup.lambda_handler(
        sqs_event_factory(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert object_exists(s3_bucket, object_id)
    stored = storage_table.get_item(Key={"id": object_id})["Item"]
    assert constants.OBJECT_DELETING in stored
    assert queued == [
        (
            {"recheck": True, "objects": [[object_id, [DEFAULT_STORAGE_ID]]]},
            constants.OBJECT_CLEANUP_RECHECK_DELAY_SECS,
        )
    ]
    s3_bucket.delete_objects(Delete={"Objects": [{"Key": object_id}]})
    storage_table.delete_item(Key={"id": object_id})


def test_recheck_deletes_object_that_is_still_unused(
    sqs_object_cleanup, lambda_context, s3_bucket, storage_table
):
    """The delayed re-check deletes a marked object that nothing reused."""
    # pylint: disable=import-outside-toplevel
    import constants

    object_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"unused")
    storage_table.put_item(
        Item={
            "id": object_id,
            "flow_id": str(uuid.uuid4()),
            "storage_id": DEFAULT_STORAGE_ID,
            constants.OBJECT_DELETING: 1,
        }
    )

    response = sqs_object_cleanup.lambda_handler(
        recheck_event(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert not object_exists(s3_bucket, object_id)
    assert "Item" not in storage_table.get_item(Key={"id": object_id})


def test_recheck_keeps_object_reused_before_it_was_marked(
    sqs_object_cleanup, lambda_context, s3_bucket, storage_table, segments_table
):
    """A segment that reused the object just before it was marked keeps it: the
    re-check finds the segment, so the object is kept and the mark removed."""
    # pylint: disable=import-outside-toplevel
    import constants

    object_id = str(uuid.uuid4())
    flow_id = str(uuid.uuid4())
    s3_bucket.put_object(Key=object_id, Body=b"reused")
    storage_table.put_item(
        Item={
            "id": object_id,
            "flow_id": str(uuid.uuid4()),
            "storage_id": DEFAULT_STORAGE_ID,
            constants.OBJECT_DELETING: 1,
        }
    )
    segments_table.put_item(
        Item={
            "flow_id": flow_id,
            "timerange_end": 999,
            "object_id": object_id,
            "storage_ids": [DEFAULT_STORAGE_ID],
        }
    )

    response = sqs_object_cleanup.lambda_handler(
        recheck_event(object_id, [DEFAULT_STORAGE_ID]), lambda_context
    )

    assert response["batchItemFailures"] == []
    assert object_exists(s3_bucket, object_id)
    stored = storage_table.get_item(Key={"id": object_id})["Item"]
    assert constants.OBJECT_DELETING not in stored
    s3_bucket.delete_objects(Delete={"Objects": [{"Key": object_id}]})
    storage_table.delete_item(Key={"id": object_id})
    segments_table.delete_item(Key={"flow_id": flow_id, "timerange_end": 999})
