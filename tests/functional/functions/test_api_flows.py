import json
import os
import uuid
from http import HTTPStatus

import constants
import pytest

# pylint: disable=no-name-in-module
from conftest import ALTERNATIVE_STORAGE_ID, DEFAULT_STORAGE_ID

pytestmark = [
    pytest.mark.functional,
]

############
# FIXTURES #
############


@pytest.fixture(scope="module")
def existing_object_id():
    """
    Provides a unique object ID that already exists in the storage table.

    Returns:
        str: A unique test object identifier with UUID
    """
    yield f"test-object-{str(uuid.uuid4())}"


@pytest.fixture(scope="module")
def sample_flow_id():
    """
    Provides a unique flow ID for testing.

    Returns:
        str: A UUID string representing a flow ID
    """
    yield str(uuid.uuid4())


@pytest.fixture(scope="module", autouse=True)
# pylint: disable=redefined-outer-name
def aws_setup(
    storage_table,
    existing_object_id,
    sample_flow_id,
):
    """
    Sets up test data in AWS resources before tests run.

    Creates an entry in the storage table with the test object ID and flow ID.

    Args:
        storage_table: The DynamoDB storage table fixture
        existing_object_id: The test object ID fixture
        sample_flow_id: The test flow ID fixture
    """
    storage_table.put_item(
        Item={
            "id": existing_object_id,
            "flow_id": sample_flow_id,
            "expire_at": None,
        }
    )
    yield


@pytest.fixture(scope="module")
def api_flows():
    """
    Import api_flows Lambda handler after moto is active.

    Returns:
        module: The api_flows Lambda handler module
    """
    # pylint: disable=import-outside-toplevel
    from api_flows import app

    return app


#########
# TESTS #
#########


@pytest.mark.parametrize(
    "body_value,media_objects_length",
    [
        ({}, constants.DEFAULT_PUT_LIMIT),
        ({"limit": 5}, 5),
        ({"object_ids": [str(uuid.uuid4()) for _ in range(2)]}, 2),
    ],
)
# pylint: disable=redefined-outer-name
def test_POST_storage_returns_201_with_default_storage_objects_when_flow_exists(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    storage_table,
    sample_flow_id,
    body_value,
    media_objects_length,
):
    """
    Verifies that a POST request to the storage endpoint returns 201 Created
    with the expected default storage objects when the flow exists and all parameters are valid.

    Tests various combinations of request body parameters including default limit,
    custom limit, and specific object IDs.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body=body_value,
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])
    media_objects = response_body["media_objects"]

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    if "object_ids" in body_value:
        assert set(body_value["object_ids"]) == set(
            media_object["object_id"] for media_object in media_objects
        )
    else:
        assert len(media_objects) == media_objects_length
    for media_object in media_objects:
        put_url = media_object.get("put_url")
        assert put_url
        assert isinstance(put_url, dict)
        assert put_url.get("url")
        assert put_url["url"].startswith(f"https://{os.environ['BUCKET']}.s3.")
        assert "x-amz-signature=" in put_url["url"].lower()
        assert put_url.get("content-type")
        # presigned defaults to True when not requested and is flagged in the response
        assert media_object.get("presigned") is True
        assert media_object.get("object_id")
        # Check expected items are present in the storage_table
        item = storage_table.get_item(Key={"id": media_object["object_id"]})["Item"]
        assert item is not None
        assert item.get("expire_at")
        assert item["storage_id"] == DEFAULT_STORAGE_ID


@pytest.mark.parametrize(
    "presigned",
    [True, False],
)
# pylint: disable=redefined-outer-name
def test_POST_storage_returns_201_with_expected_presigned_urls_when_requested(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
    presigned,
):
    """
    Verifies that a POST request to the storage endpoint honours the requested
    `presigned` mode: presigned URLs carry an `x-amz-signature` and are
    flagged with `presigned: true`, while non-presigned URLs are direct S3 URLs
    (identical in syntax to the GET-side direct URLs) with no `presigned` flag.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={"limit": 3, "presigned": presigned},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])
    media_objects = response_body["media_objects"]

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert len(media_objects) == 3
    for media_object in media_objects:
        put_url = media_object.get("put_url")
        assert put_url
        assert put_url["url"].startswith(f"https://{os.environ['BUCKET']}.s3.")
        assert put_url.get("content-type")
        if presigned:
            assert "x-amz-signature=" in put_url["url"].lower()
            assert media_object.get("presigned") is True
        else:
            # Direct URL matches the GET-side syntax: no query string / signing
            assert put_url["url"] == (
                f"https://{os.environ['BUCKET']}.s3."
                f"{os.environ['BUCKET_REGION']}.amazonaws.com/"
                f"{media_object['object_id']}"
            )
            assert "presigned" not in media_object


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_201_with_alternative_storage_objects_when_flow_exists(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    storage_table,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 201 Created
    with the expected alternative storage objects when the flow exists and all parameters are valid.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={"limit": 1, "storage_id": ALTERNATIVE_STORAGE_ID},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])
    media_objects = response_body["media_objects"]

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert len(media_objects) == 1
    for media_object in media_objects:
        put_url = media_object.get("put_url")
        assert put_url
        assert isinstance(put_url, dict)
        assert put_url.get("url")
        assert put_url["url"].startswith("https://alternative-storage.s3.")
        assert media_object.get("object_id")
        # Check expected items are present in the storage_table
        item = storage_table.get_item(Key={"id": media_object["object_id"]})["Item"]
        assert item is not None
        assert item.get("expire_at")
        assert item["storage_id"] == ALTERNATIVE_STORAGE_ID


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_400_with_storage_id_not_exists(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 400 Bad Request
    when the supplied storage_id does not exist.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={"limit": 1, "storage_id": "90000000-0000-1000-8000-000000000000"},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body["message"] == "Invalid storage backend identifier"


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_400_with_invalid_storage_id(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 400 Bad Request
    when the supplied storage_id is not valid.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={"limit": 1, "storage_id": "invalid"},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        response_body.get("message")[0]["msg"]
        == "String should match pattern '^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'"
    )


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_404_when_flow_not_exists(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 404 Not Found
    when attempting to access a flow that does not exist in the database.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body.get("message") == "The requested flow does not exist."


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_403_when_flow_is_readonly(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 403 Forbidden
    when attempting to modify a flow that is marked as read-only.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                    "read_only": True,
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.FORBIDDEN.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        response_body.get("message")
        == "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
    )


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_400_when_requested_object_id_already_exists(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    existing_object_id,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 400 Bad Request
    when attempting to create storage for an object ID that already exists.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={"object_ids": [existing_object_id, str(uuid.uuid4())]},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        response_body.get("message")
        == "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
    )


@pytest.mark.parametrize(
    "body_value,expected_message",
    [
        (
            "test",
            "Input should be a valid dictionary or object to extract fields from",
        ),
        (
            {"limit": "unable to case to int"},
            "Input should be a valid integer, unable to parse string as an integer",
        ),
        ({"object_ids": [1, 2]}, "Input should be a valid string"),
    ],
)
# pylint: disable=redefined-outer-name
def test_POST_storage_returns_400_with_validation_errors_for_invalid_body_parameters(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
    body_value,
    expected_message,
):
    """
    Verifies that a POST request to the storage endpoint returns 400 Bad Request
    with appropriate validation error messages when provided with invalid body parameters.

    Tests various invalid input scenarios:
    - Non-dictionary body
    - Non-integer limit value
    - Non-string object IDs
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                    "container": "video/mp2t",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body=body_value,
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body.get("message")[0]["msg"] == expected_message


# pylint: disable=redefined-outer-name
def test_POST_storage_returns_400_when_flow_missing_required_container_attribute(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    sample_flow_id,
):
    """
    Verifies that a POST request to the storage endpoint returns 400 Bad Request
    when the flow exists but is missing the required 'container' attribute.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "flow": {
                    "id": sample_flow_id,
                    "source_id": str(uuid.uuid4()),
                    "format": "urn:x-nmos:format:multi",
                }
            }
        ]
    }
    event = api_event_factory(
        "POST",
        f"/flows/{sample_flow_id}/storage",
        query_params=None,
        json_body={},
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        response_body.get("message")
        == "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
    )


@pytest.mark.parametrize(
    "property_name,body_value",
    [
        ("read_only", "true"),
        ("read_only", 1),
        ("max_bit_rate", True),
        ("max_bit_rate", "128"),
        ("max_bit_rate", -1),
        ("avg_bit_rate", True),
        ("avg_bit_rate", "128"),
        ("avg_bit_rate", -1),
        ("status", "invalid"),
        ("status", 1),
    ],
)
# pylint: disable=redefined-outer-name
def test_PUT_flow_property_returns_400_when_body_type_is_coerced(
    lambda_context, api_event_factory, api_flows, property_name, body_value
):
    """
    Verifies that single-value Flow properties reject values of the wrong JSON
    type rather than coercing them (e.g. the string "true" for a boolean).
    """
    # Arrange
    event = api_event_factory(
        "PUT",
        f"/flows/{uuid.uuid4()}/{property_name}",
        json_body=body_value,
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_body["message"][0]["loc"][0] == "body"


@pytest.mark.parametrize(
    "property_name,body_value",
    [
        ("read_only", True),
        ("max_bit_rate", 128),
        ("max_bit_rate", 0),
        ("avg_bit_rate", 128),
        ("avg_bit_rate", 0),
        ("status", "closed_complete"),
    ],
)
# pylint: disable=redefined-outer-name,unused-argument
def test_PUT_flow_property_accepts_correct_body_type(
    lambda_context,
    api_event_factory,
    api_flows,
    mock_neptune_client,
    property_name,
    body_value,
):
    """
    Verifies that correctly typed values pass validation and reach the handler,
    which returns 404 as the Flow does not exist.
    """
    # Arrange
    event = api_event_factory(
        "PUT",
        f"/flows/{uuid.uuid4()}/{property_name}",
        json_body=body_value,
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value


@pytest.mark.parametrize(
    "flow_exists,expected_status",
    [
        (False, HTTPStatus.CREATED.value),
        (True, HTTPStatus.NO_CONTENT.value),
    ],
)
# pylint: disable=redefined-outer-name,too-many-arguments,too-many-positional-arguments
def test_PUT_flow_preserves_explicit_empty_metadata_version(
    lambda_context,
    api_event_factory,
    api_flows,
    monkeypatch,
    flow_exists,
    expected_status,
):
    """
    Verifies that an explicitly supplied empty metadata_version is preserved on
    both Flow creation and update rather than treated as an omitted value.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    source_id = str(uuid.uuid4())
    flow_body = {
        "id": flow_id,
        "source_id": source_id,
        "format": "urn:x-nmos:format:multi",
        "metadata_version": "",
    }
    stored_flow = {}

    def query_node(_record_type, _record_id):
        if not flow_exists:
            raise ValueError
        return {
            "id": flow_id,
            "source_id": source_id,
            "format": "urn:x-nmos:format:multi",
            "metadata_version": "existing-version",
        }

    def merge_source_flow(flow_dict, _existing_item):
        stored_flow.update(flow_dict)
        return flow_dict

    monkeypatch.setattr(api_flows, "query_node", query_node)
    monkeypatch.setattr(api_flows, "merge_source_flow", merge_source_flow)
    monkeypatch.setattr(api_flows, "get_username", lambda _request_context: "pytest")
    monkeypatch.setattr(api_flows, "get_event_resources", lambda _item: [])
    monkeypatch.setattr(api_flows, "publish_event", lambda *_args: None)
    event = api_event_factory(
        "PUT",
        f"/flows/{flow_id}",
        json_body=flow_body,
    )

    # Act
    response = api_flows.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == expected_status
    assert stored_flow["metadata_version"] == ""
    if not flow_exists:
        assert json.loads(response["body"])["metadata_version"] == ""


# pylint: disable=redefined-outer-name
def test_DELETE_flow_persists_delete_request_before_enqueueing(
    lambda_context,
    api_event_factory,
    api_flows,
    monkeypatch,
):
    """
    Verifies that DELETE /flows/{flowId} with a non-empty timerange writes the
    delete request to Neptune before sending it to the delete queue, so the
    worker never receives a message for a node that does not yet exist.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    calls = []
    monkeypatch.setattr(api_flows, "query_node", lambda *_args: {"id": flow_id})
    monkeypatch.setattr(api_flows, "get_flow_timerange", lambda _flow_id: "[0:0_10:0)")
    monkeypatch.setattr(
        api_flows,
        "merge_delete_request",
        lambda item: calls.append(("merge_delete_request", item["id"])),
    )
    monkeypatch.setattr(
        api_flows,
        "put_message",
        lambda _queue, item: calls.append(("put_message", item["id"])),
    )
    event = api_event_factory("DELETE", f"/flows/{flow_id}")
    event["requestContext"]["authorizer"] = {"username": "pytest"}

    # Act
    response = api_flows.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.ACCEPTED.value
    request_id = json.loads(response["body"])["id"]
    assert calls == [
        ("merge_delete_request", request_id),
        ("put_message", request_id),
    ]


# pylint: disable=redefined-outer-name
def test_DELETE_flow_with_segments_deletes_segments_across_all_time(
    lambda_context,
    api_event_factory,
    api_flows,
    monkeypatch,
):
    """
    Verifies that DELETE /flows/{flowId} on a Flow with segments creates a
    delete request covering all time ("_"), so every segment is removed
    regardless of how the stored segments are arranged.
    """
    # Arrange
    flow_id = str(uuid.uuid4())
    queued = []
    monkeypatch.setattr(api_flows, "query_node", lambda *_args: {"id": flow_id})
    monkeypatch.setattr(api_flows, "get_flow_timerange", lambda _flow_id: "[5:0_40:0)")
    monkeypatch.setattr(api_flows, "merge_delete_request", lambda _item: None)
    monkeypatch.setattr(
        api_flows, "put_message", lambda _queue, item: queued.append(item)
    )
    event = api_event_factory("DELETE", f"/flows/{flow_id}")
    event["requestContext"]["authorizer"] = {"username": "pytest"}

    # Act
    response = api_flows.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.ACCEPTED.value
    body = json.loads(response["body"])
    assert body["delete_flow"] is True
    assert body["timerange_to_delete"] == "_"
    assert body["timerange_remaining"] == "_"
    assert queued[0]["timerange_remaining"] == "_"
