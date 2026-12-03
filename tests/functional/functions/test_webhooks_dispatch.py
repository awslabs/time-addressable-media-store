"""What WebhooksFunction does for an event, with and without matching webhooks.

These tests pin down the behaviour that changes to webhook matching must keep
with default settings: one Neptune query per event, nothing sent when no webhook
matches, one message per matching webhook, and a "created" webhook moved to
"started" when it first matches.
"""

import json
import os
import uuid

import boto3
import pytest

# pylint: disable=no-name-in-module
from conftest import DEFAULT_STORAGE_ID, serialise_dict

pytestmark = [
    pytest.mark.functional,
]

FLOW_ID = str(uuid.uuid4())


############
# FIXTURES #
############


@pytest.fixture(scope="module")
def webhooks():
    """Import the webhooks Lambda handler after moto is active."""
    # pylint: disable=import-outside-toplevel
    from webhooks import app

    return app


@pytest.fixture(autouse=True)
def isolate_test(mock_neptune_client):
    """Start each test with an empty webhooks queue and a zero Neptune call count."""
    drain_webhooks_queue()
    mock_neptune_client.execute_open_cypher_query.reset_mock()


#############
# FUNCTIONS #
#############


def drain_webhooks_queue():
    """Receive and delete every message on the webhooks queue, returning bodies."""
    client = boto3.client("sqs", region_name=os.environ["AWS_DEFAULT_REGION"])
    bodies = []
    while True:
        response = client.receive_message(
            QueueUrl=os.environ["WEBHOOKS_QUEUE_URL"], MaxNumberOfMessages=10
        )
        messages = response.get("Messages", [])
        if not messages:
            return bodies
        for message in messages:
            bodies.append(json.loads(message["Body"]))
            client.delete_message(
                QueueUrl=os.environ["WEBHOOKS_QUEUE_URL"],
                ReceiptHandle=message["ReceiptHandle"],
            )


def segments_added_event():
    return {
        "detail-type": "flows/segments_added",
        "resources": [f"tams:flow:{FLOW_ID}"],
        "detail": {
            "flow_id": FLOW_ID,
            "segments": [
                {
                    "object_id": str(uuid.uuid4()),
                    "timerange": "[0:0_2:0)",
                    "timerange_start": 0,
                    "timerange_end": 1999999999,
                    "storage_ids": [DEFAULT_STORAGE_ID],
                }
            ],
        },
    }


def flows_updated_event():
    return {
        "detail-type": "flows/updated",
        "resources": [f"tams:flow:{FLOW_ID}"],
        "detail": {"flow": {"id": FLOW_ID, "collected_by": []}},
    }


EVENT_CASES = [
    pytest.param(segments_added_event, id="flows-segments_added"),
    pytest.param(flows_updated_event, id="flows-updated"),
]


def webhook_record(status, event_type):
    return {
        "id": str(uuid.uuid4()),
        "status": status,
        "events": [event_type],
        "url": "https://example.com/hook",
    }


#########
# TESTS #
#########


# pylint: disable=redefined-outer-name
@pytest.mark.parametrize("make_event", EVENT_CASES)
def test_no_matching_webhook_sends_nothing(
    lambda_context, webhooks, mock_neptune_client, make_event
):
    """With no matching webhook, the only Neptune query is the match itself and
    nothing is sent for delivery."""
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}

    # Act
    webhooks.lambda_handler(make_event(), lambda_context)

    # Assert
    assert mock_neptune_client.execute_open_cypher_query.call_count == 1
    assert not drain_webhooks_queue()


def test_no_matching_webhook_skips_segment_preparation(
    lambda_context, webhooks, mock_neptune_client, monkeypatch
):
    """With no matching webhook, a flows/segments_added event is not prepared
    for delivery: no storage backend lookups and no get_urls are built."""
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}
    for name in (
        "get_default_storage_backend",
        "get_storage_backend",
        "populate_get_urls",
    ):
        monkeypatch.setattr(
            webhooks,
            name,
            lambda *_args, _name=name, **_kwargs: pytest.fail(
                f"{_name} must not run when no webhook matches"
            ),
        )

    # Act
    webhooks.lambda_handler(segments_added_event(), lambda_context)

    # Assert
    assert not drain_webhooks_queue()


@pytest.mark.parametrize("make_event", EVENT_CASES)
def test_matching_started_webhook_receives_event(
    lambda_context, webhooks, mock_neptune_client, make_event
):
    """A matching webhook that is already started gets one message and its
    status is not written."""
    # Arrange
    event = make_event()
    webhook = webhook_record("started", event["detail-type"])
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [{"webhook": serialise_dict(webhook)}]
    }

    # Act
    webhooks.lambda_handler(event, lambda_context)

    # Assert
    assert mock_neptune_client.execute_open_cypher_query.call_count == 1
    messages = drain_webhooks_queue()
    assert [message["item"]["id"] for message in messages] == [webhook["id"]]
    assert messages[0]["event"]["detail-type"] == event["detail-type"]


@pytest.mark.parametrize("make_event", EVENT_CASES)
def test_matching_created_webhook_is_started_and_receives_event(
    lambda_context, webhooks, mock_neptune_client, make_event
):
    """A matching webhook still in "created" is set to "started" when it first
    matches, and gets the event."""
    # Arrange
    event = make_event()
    webhook = webhook_record("created", event["detail-type"])
    # Both the match and the status write return the webhook.
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [{"webhook": serialise_dict(webhook)}]
    }

    # Act
    webhooks.lambda_handler(event, lambda_context)

    # Assert
    queries = [
        call.kwargs["openCypherQuery"]
        for call in mock_neptune_client.execute_open_cypher_query.call_args_list
    ]
    assert len(queries) == 2
    assert 'webhook.status = "started"' in queries[1]
    assert webhook["id"] in queries[1]
    messages = drain_webhooks_queue()
    assert [message["item"]["id"] for message in messages] == [webhook["id"]]


def test_only_matching_webhooks_receive_event(
    lambda_context, webhooks, mock_neptune_client
):
    """Each webhook the match returns gets exactly one message."""
    # Arrange
    event = flows_updated_event()
    matched = [webhook_record("started", "flows/updated") for _ in range(3)]
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [{"webhook": serialise_dict(webhook)} for webhook in matched]
    }

    # Act
    webhooks.lambda_handler(event, lambda_context)

    # Assert
    messages = drain_webhooks_queue()
    assert sorted(message["item"]["id"] for message in messages) == sorted(
        webhook["id"] for webhook in matched
    )
