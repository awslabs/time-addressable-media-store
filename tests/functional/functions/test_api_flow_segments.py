import json
import uuid
from http import HTTPStatus

import pytest
from schema import Flowsegmentpost

pytestmark = [
    pytest.mark.functional,
]


@pytest.fixture(scope="module")
def api_flow_segments():
    """Import the Flow Segments Lambda handler after moto is active."""
    # pylint: disable=import-outside-toplevel
    from api_flow_segments import app

    return app


@pytest.mark.parametrize(
    ("timerange", "expected_message"),
    [
        (
            "()",
            "Bad request. The timerange of the segment MUST NOT be empty.",
        ),
        (
            "[1:0_",
            "Bad request. The timerange of the segment MUST have a finite start and end.",
        ),
        (
            "_2:0)",
            "Bad request. The timerange of the segment MUST have a finite start and end.",
        ),
        (
            "_",
            "Bad request. The timerange of the segment MUST have a finite start and end.",
        ),
        (
            "(1:0_2:0)",
            "Bad request. The timerange start of the segment MUST be inclusive.",
        ),
    ],
)
# pylint: disable=redefined-outer-name
def test_process_single_segment_rejects_invalid_timeranges(
    api_flow_segments, monkeypatch, timerange, expected_message
):
    """Segment ranges must be non-empty, bounded and start-inclusive."""
    monkeypatch.setattr(
        api_flow_segments,
        "validate_object_id",
        lambda *_: pytest.fail(
            "Object validation must not run for an invalid timerange"
        ),
    )
    segment = Flowsegmentpost(object_id="test-object", timerange=timerange)

    result = api_flow_segments.process_single_segment({"id": "test-flow"}, segment)

    assert result.error.summary == expected_message


# pylint: disable=redefined-outer-name
def test_DELETE_flow_segments_persists_delete_request_before_enqueueing(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    monkeypatch,
):
    """
    Verifies that DELETE /flows/{flowId}/segments with a timerange writes the
    delete request to Neptune before sending it to the delete queue, so the
    worker never receives a message for a node that does not yet exist.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    calls = []
    monkeypatch.setattr(api_flow_segments, "query_node", lambda *_args: {"id": flow_id})
    monkeypatch.setattr(
        api_flow_segments,
        "merge_delete_request",
        lambda item: calls.append(("merge_delete_request", item["id"])),
    )
    monkeypatch.setattr(
        api_flow_segments,
        "put_message",
        lambda _queue, item: calls.append(("put_message", item["id"])),
    )
    event = api_event_factory(
        "DELETE",
        f"/flows/{flow_id}/segments",
        query_params={"timerange": "[0:0_5:0)"},
    )
    event["requestContext"]["authorizer"] = {"username": "pytest"}

    # Act
    response = api_flow_segments.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.ACCEPTED.value
    request_id = json.loads(response["body"])["id"]
    assert calls == [
        ("merge_delete_request", request_id),
        ("put_message", request_id),
    ]


# pylint: disable=redefined-outer-name
def test_DELETE_flow_segments_without_timerange_deletes_all_time(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    monkeypatch,
):
    """
    Verifies that DELETE /flows/{flowId}/segments without a timerange creates a
    delete request covering all time ("_"), the spec default, rather than a
    range computed from the stored segments.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    queued = []
    monkeypatch.setattr(api_flow_segments, "query_node", lambda *_args: {"id": flow_id})
    monkeypatch.setattr(api_flow_segments, "merge_delete_request", lambda _item: None)
    monkeypatch.setattr(
        api_flow_segments, "put_message", lambda _queue, item: queued.append(item)
    )
    event = api_event_factory("DELETE", f"/flows/{flow_id}/segments")
    event["requestContext"]["authorizer"] = {"username": "pytest"}

    # Act
    response = api_flow_segments.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.ACCEPTED.value
    body = json.loads(response["body"])
    assert body["timerange_to_delete"] == "_"
    assert body["timerange_remaining"] == "_"
    assert queued[0]["timerange_remaining"] == "_"
    # The accepted time travels on the message but is not part of the response
    assert queued[0]["accepted_at"] > 0
    assert "accepted_at" not in body


# pylint: disable=redefined-outer-name
def test_POST_flow_segments_rejects_get_url_that_is_not_http(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    monkeypatch,
):
    """
    Verifies that registering a segment whose get_urls url is not an absolute
    http(s) URL is rejected with 400 before the Flow is looked up.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    monkeypatch.setattr(
        api_flow_segments,
        "query_node",
        lambda *_args: pytest.fail("The request body must be rejected first"),
    )
    event = api_event_factory(
        "POST",
        f"/flows/{flow_id}/segments",
        json_body={
            "object_id": "external-object",
            "timerange": "[0:0_1:0)",
            "get_urls": [{"label": "external", "url": "file:///etc/passwd"}],
        },
    )

    # Act
    response = api_flow_segments.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert "string_pattern_mismatch" in {
        error["type"] for error in response_body["message"]
    }


# pylint: disable=redefined-outer-name
def test_concurrent_registration_cannot_overwrite_a_segment(
    api_flow_segments, monkeypatch, segments_table, storage_table
):
    """
    Verifies that a registration which passed the overlap check before another
    request wrote a segment with the same timerange end is rejected, leaving
    the existing segment and the new Object's allocation unchanged.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    existing_object_id = str(uuid.uuid4())
    new_object_id = str(uuid.uuid4())
    existing_segment = {
        "flow_id": flow_id,
        "timerange_end": 9_999_999_999,
        "timerange_start": 0,
        "timerange": "[0:0_10:0)",
        "object_id": existing_object_id,
    }
    segments_table.put_item(Item=existing_segment)
    storage_table.put_item(
        Item={"id": new_object_id, "flow_id": flow_id, "expire_at": 4_102_444_800}
    )
    # The other request's segment was written after this one's overlap check
    monkeypatch.setattr(
        api_flow_segments, "check_overlapping_segments", lambda *_args: False
    )
    segment = Flowsegmentpost(object_id=new_object_id, timerange="[5:0_10:0)")

    # Act
    result = api_flow_segments.process_single_segment({"id": flow_id}, segment)

    # Assert
    assert result.error.summary == (
        "Bad request. The timerange of the segment MUST NOT overlap any other "
        "segment in the same Flow."
    )
    stored_segment = segments_table.get_item(
        Key={"flow_id": flow_id, "timerange_end": 9_999_999_999}
    )["Item"]
    assert stored_segment["object_id"] == existing_object_id
    # The claim was not applied, so the allocation still expires
    assert "expire_at" in storage_table.get_item(Key={"id": new_object_id})["Item"]


# pylint: disable=redefined-outer-name
def test_registration_fails_when_object_removed_before_write(
    api_flow_segments, monkeypatch, segments_table, storage_table
):
    """
    Verifies that a registration whose Object record is removed between
    validation and the write is rejected, and that neither the segment nor a
    partial Object record is written.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    object_id = str(uuid.uuid4())
    # Validation saw an allocation that has since expired and been removed
    monkeypatch.setattr(
        api_flow_segments,
        "validate_object_id",
        lambda *_args: {
            "valid": True,
            "storage_id": None,
            "init_object_id": None,
            "init_storage_id": None,
            "object_timerange": "[0:0_1:0)",
            "message": None,
            "claim": [
                {
                    "op": "update",
                    "key": {"id": object_id},
                    "UpdateExpression": "REMOVE expire_at SET timerange = :timerange",
                    "ExpressionAttributeValues": {":timerange": "[0:0_1:0)"},
                }
            ],
        },
    )
    segment = Flowsegmentpost(object_id=object_id, timerange="[0:0_1:0)")

    # Act
    result = api_flow_segments.process_single_segment({"id": flow_id}, segment)

    # Assert
    assert result.error.summary == (
        "Bad request. The Object is being deleted, or was changed by another "
        "request while this segment was being registered."
    )
    assert "Item" not in segments_table.get_item(
        Key={"flow_id": flow_id, "timerange_end": 999_999_999}
    )
    assert "Item" not in storage_table.get_item(Key={"id": object_id})


# pylint: disable=redefined-outer-name
def test_registered_segment_records_write_time_without_returning_it(
    lambda_context, api_event_factory, api_flow_segments, monkeypatch, segments_table
):
    """
    Verifies that a registered segment row records when it was written, for
    delete requests, and that the write time is not returned by the API.
    """
    # pylint: disable=import-outside-toplevel
    import constants

    # Arrange
    flow_id = str(uuid.uuid4())
    object_id = str(uuid.uuid4())
    monkeypatch.setattr(
        api_flow_segments, "update_flow_segments_updated", lambda _id: []
    )
    monkeypatch.setattr(api_flow_segments, "publish_event", lambda *_args: None)
    monkeypatch.setattr(api_flow_segments, "check_node_exists", lambda *_args: True)
    segment = Flowsegmentpost(
        object_id=object_id,
        timerange="[0:0_1:0)",
        get_urls=[{"label": "external", "url": f"https://example.com/{object_id}"}],
    )

    # Act
    result = api_flow_segments.process_single_segment(
        {"id": flow_id, "source_id": str(uuid.uuid4())}, segment
    )
    event = api_event_factory("GET", f"/flows/{flow_id}/segments")
    response = api_flow_segments.lambda_handler(event, lambda_context)

    # Assert
    assert result is None
    stored = segments_table.get_item(
        Key={"flow_id": flow_id, "timerange_end": 999_999_999}
    )["Item"]
    assert stored[constants.SEGMENT_WRITTEN_AT] > 0
    assert response["statusCode"] == HTTPStatus.OK.value
    returned = json.loads(response["body"])
    assert [item["object_id"] for item in returned] == [object_id]
    assert constants.SEGMENT_WRITTEN_AT not in returned[0]


# pylint: disable=redefined-outer-name
def test_registration_cannot_reuse_object_marked_for_deletion(
    api_flow_segments, segments_table, storage_table
):
    """
    Verifies that a segment cannot reuse an Object that object cleanup has
    marked for deletion, and that no segment is written.
    """
    # pylint: disable=import-outside-toplevel
    import constants

    # Arrange
    flow_id = str(uuid.uuid4())
    object_id = str(uuid.uuid4())
    storage_table.put_item(
        Item={
            "id": object_id,
            "flow_id": str(uuid.uuid4()),
            "timerange": "[0:0_1:0)",
            constants.OBJECT_DELETING: 1,
        }
    )
    segment = Flowsegmentpost(object_id=object_id, timerange="[0:0_1:0)")

    # Act
    result = api_flow_segments.process_single_segment({"id": flow_id}, segment)

    # Assert
    assert result.error.summary == (
        "Bad request. The Object is being deleted, or was changed by another "
        "request while this segment was being registered."
    )
    assert "Item" not in segments_table.get_item(
        Key={"flow_id": flow_id, "timerange_end": 999_999_999}
    )


# pylint: disable=redefined-outer-name
def test_GET_segments_ends_page_early_when_it_would_be_too_large(
    lambda_context, api_event_factory, api_flow_segments, monkeypatch, segments_table
):
    """
    Verifies that a page of segments too large to return ends early with a
    continuation key, that following the keys returns every segment once, and
    that HEAD still describes the page as stored.
    """
    # pylint: disable=import-outside-toplevel
    import constants

    # Arrange
    flow_id = str(uuid.uuid4())
    timerange_ends = []
    for n in range(5):
        timerange_end = (n + 1) * 1_000_000_000 - 1
        timerange_ends.append(timerange_end)
        segments_table.put_item(
            Item={
                "flow_id": flow_id,
                "timerange": f"[{n}:0_{n + 1}:0)",
                "timerange_start": n * 1_000_000_000,
                "timerange_end": timerange_end,
                "object_id": str(uuid.uuid4()),
                "get_urls": [
                    {"label": "external", "url": "https://example.com/" + "a" * 1000}
                ],
            }
        )
    monkeypatch.setattr(api_flow_segments, "check_node_exists", lambda *_args: True)
    # About two of these segments fit in the budget
    monkeypatch.setattr(constants, "MAX_RESPONSE_ITEMS_BYTES", 2500)

    # Act
    pages = []
    page_key = None
    while True:
        query_params = {"limit": "5"}
        if page_key:
            query_params["page"] = page_key
        event = api_event_factory(
            "GET", f"/flows/{flow_id}/segments", query_params=query_params
        )
        response = api_flow_segments.lambda_handler(event, lambda_context)
        headers = {k: v[0] for k, v in response["multiValueHeaders"].items()}
        pages.append((json.loads(response["body"]), headers))
        page_key = headers.get("X-Paging-NextKey")
        if not page_key or len(pages) > 5:
            break
    head_event = api_event_factory(
        "HEAD", f"/flows/{flow_id}/segments", query_params={"limit": "5"}
    )
    head_response = api_flow_segments.lambda_handler(head_event, lambda_context)

    # Assert
    first_body, first_headers = pages[0]
    assert len(first_body) < 5
    assert first_headers["X-Paging-Count"] == str(len(first_body))
    assert first_headers["X-Paging-NextKey"] == str(timerange_ends[len(first_body) - 1])
    assert first_headers["X-Paging-Limit"] == str(len(first_body))
    returned = [item["timerange"] for body, _ in pages for item in body]
    assert returned == [f"[{n}:0_{n + 1}:0)" for n in range(5)]
    assert "X-Paging-NextKey" not in pages[-1][1]
    assert head_response["multiValueHeaders"]["X-Paging-Count"] == ["5"]
