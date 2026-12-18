# pylint: disable=too-many-lines
import json
import uuid
from http import HTTPStatus

import pytest

# pylint: disable=no-name-in-module
from conftest import (
    ALTERNATIVE_STORAGE_ID,
    DEFAULT_STORAGE_ID,
    ID_404,
    STORE_NAME,
)

pytestmark = [
    pytest.mark.functional,
]

############
# FIXTURES #
############


@pytest.fixture(scope="module")
def webhook_ids():
    return [
        "00000000-0000-1000-8000-000000000001",
        "00000000-0000-1000-8000-000000000002",
        "00000000-0000-1000-8000-000000000003",
    ]


@pytest.fixture(scope="module")
def stub_webhook_basic():
    """Basic webhook configuration for testing."""
    return {
        "url": "https://hook.example.com",
        "api_key_name": "Authorization",
        "events": ["flows/created", "flows/updated", "flows/deleted"],
    }


@pytest.fixture(scope="module")
def stub_webhook_tags():
    return {
        "url": "https://hook.example.com",
        "api_key_name": "Authorization",
        "events": ["sources/created", "sources/updated", "sources/deleted"],
        "tags": {"auth_classes": ["news", "sports"]},
    }


@pytest.fixture
def neptune_replies(monkeypatch, mock_neptune_client):
    """Answer successive Neptune queries with the given result rows, in order,
    and return the list of queries run. monkeypatch restores the module-scoped
    mock afterwards, so later tests keep its default empty result."""

    def _install(*replies):
        queries = []
        remaining = iter(replies)

        def respond(openCypherQuery):
            queries.append(openCypherQuery)
            return {"results": next(remaining)}

        monkeypatch.setattr(
            mock_neptune_client.execute_open_cypher_query, "side_effect", respond
        )
        return queries

    return _install


@pytest.fixture(scope="module")
def api_service():
    """
    Import api_service Lambda handler after moto is active.

    Returns:
        module: The api_service Lambda handler module
    """
    # pylint: disable=import-outside-toplevel
    from api_service import app

    return app


#########
# TESTS #
#########


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Root_Endpoints(
    lambda_context, api_event_factory, api_service, method, check_body
):
    """
    Verifies that HEAD/GET requests to root return 200 OK.
    GET also validates response body contains correct endpoints.
    """
    # Arrange
    event = api_event_factory(method, "/")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert set(
            ["service", "flows", "sources", "objects", "flow-delete-requests"]
        ) == set(response_body)


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_Service_Information(
    lambda_context, api_event_factory, api_service, method, check_body
):
    """
    Verifies that HEAD/GET requests for service information return 200 OK.
    GET also validates response body contains correct service metadata.
    """
    # Arrange
    event = api_event_factory(method, "/service")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert "type" in response_body
        assert "api_version" in response_body
        assert "service_version" in response_body
        assert "event_stream_mechanisms" in response_body
        assert "min_object_timeout" in response_body
        assert "min_presigned_url_timeout" in response_body


@pytest.mark.parametrize(
    ("webhooks_enabled", "expected"),
    [
        pytest.param("Yes", [{"name": "webhooks"}], id="enabled"),
        pytest.param("No", None, id="disabled"),
        pytest.param(None, [{"name": "webhooks"}], id="stage-variable-missing"),
    ],
)
# pylint: disable=redefined-outer-name
def test_Service_Information_event_stream_mechanisms(
    lambda_context, api_event_factory, api_service, webhooks_enabled, expected
):
    """
    Verifies that GET /service lists webhooks in event_stream_mechanisms only
    when the stack offers them. A missing stage variable counts as enabled.
    """
    # Arrange
    event = api_event_factory("GET", "/service")
    if webhooks_enabled is None:
        del event["stageVariables"]["webhooks_enabled"]
    else:
        event["stageVariables"]["webhooks_enabled"] = webhooks_enabled

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    assert response_body.get("event_stream_mechanisms") == expected


@pytest.mark.parametrize(
    ("method", "path", "send_body"),
    [
        ("HEAD", "/service/webhooks", False),
        ("GET", "/service/webhooks", False),
        ("POST", "/service/webhooks", True),
        ("HEAD", "/service/webhooks/{webhook_id}", False),
        ("GET", "/service/webhooks/{webhook_id}", False),
        ("PUT", "/service/webhooks/{webhook_id}", True),
        ("DELETE", "/service/webhooks/{webhook_id}", False),
    ],
)
# pylint: disable=redefined-outer-name
def test_webhook_endpoints_return_404_when_disabled(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    method,
    path,
    send_body,
):
    """
    Verifies that with EnableWebhooks=No every webhook endpoint returns 404,
    as the spec does for a service that does not support webhooks, without
    reading or writing any webhook. The requests are ones that succeed when
    webhooks are enabled.
    """
    # Arrange
    webhook = {**stub_webhook_basic, "id": webhook_ids[0], "status": "created"}
    event = api_event_factory(
        method,
        path.format(webhook_id=webhook_ids[0]),
        json_body={**webhook, "api_key_value": "Bearer dummytokenvalue"}
        if send_body
        else None,
    )
    event["stageVariables"]["webhooks_enabled"] = "No"
    mock_neptune_client.execute_open_cypher_query.reset_mock()

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert (
        response_body["message"]
        == "Webhooks are not supported by this service implementation"
    )
    mock_neptune_client.execute_open_cypher_query.assert_not_called()


# pylint: disable=redefined-outer-name
def test_Update_Service_Information_POST_200(
    lambda_context, api_event_factory, api_service
):
    """
    Verifies that a POST request to update service information returns 200 OK.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service",
        json_body={
            "name": STORE_NAME,
            "description": "An example Time Addressable Media Store",
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body is None


# pylint: disable=redefined-outer-name
def test_Update_Service_Information_POST_400(
    lambda_context, api_event_factory, api_service
):
    """
    Verifies that a POST request with invalid data types returns 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service",
        json_body={
            "name": 0,
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body.get("message")[0]["msg"] == "Input should be a valid string"


# pylint: disable=redefined-outer-name,unused-argument
def test_Register_Webhook_URL_POST_400_null_field(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    stub_webhook_basic,
):
    """
    Verifies that a POST request with an explicit null for an optional field
    returns 400 Bad Request rather than treating it as omitted.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={**stub_webhook_basic, "status": None},
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_body["message"][0]["type"] == "null_not_allowed"
    assert response_body["message"][0]["loc"] == ["body", "status"]
    assert not mock_neptune_client.execute_open_cypher_query.called


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_201_create(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    stub_webhook_basic,
):
    """
    Verifies that a POST request creates a webhook and returns 201 Created.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={**stub_webhook_basic, "api_key_value": "Bearer dummytokenvalue"},
    )

    # Mock Neptune to return success for webhook creation
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": event["requestContext"]["requestId"],
                    "status": "created",
                }
            }
        ]
    }

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])
    response_headers = response["multiValueHeaders"]

    # Assert
    assert "id" in response_body
    response_body.pop("id")
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert {**stub_webhook_basic, "status": "created"} == response_body


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_201_create_tags(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    stub_webhook_tags,
):
    """
    Verifies that a POST request creates a webhook with tags and returns 201 Created.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={**stub_webhook_tags, "api_key_value": "Bearer dummytokenvalue"},
    )

    # Mock Neptune to return success for webhook creation
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_tags,
                    "tags": {
                        k: json.dumps(v) for k, v in stub_webhook_tags["tags"].items()
                    },
                    "id": event["requestContext"]["requestId"],
                    "status": "created",
                }
            }
        ]
    }

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])
    response_headers = response["multiValueHeaders"]

    # Assert
    assert "id" in response_body
    response_body.pop("id")
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert {**stub_webhook_tags, "status": "created"} == response_body


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_201_create_empty_events(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    stub_webhook_basic,
):
    """
    Verifies that a POST request with empty events list creates a webhook and returns 201 Created.
    """
    # Arrange
    webhook = {**stub_webhook_basic, "events": []}
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={**webhook, "api_key_value": "Bearer dummytokenvalue"},
    )

    # Mock Neptune to return success for webhook creation
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **webhook,
                    "id": event["requestContext"]["requestId"],
                    "status": "created",
                }
            }
        ]
    }

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])
    response_headers = response["multiValueHeaders"]

    # Assert
    assert "id" in response_body
    response_body.pop("id")
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert {**webhook, "status": "created"} == {**response_body, "events": []}


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_400_invalid_json(
    lambda_context, api_event_factory, api_service
):
    """
    Verifies that a POST request with invalid data types returns 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={
            "url": 0,
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body.get("message")[0]["msg"] == "Input should be a valid string"


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_400_missing_url(
    lambda_context, api_event_factory, api_service
):
    """
    Verifies that a POST request without URL field returns 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={
            "events": ["flows/created", "flows/updated", "flows/deleted"],
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(response_body["message"]) > 0
    assert response_body["message"][0]["type"] == "missing"
    assert response_body["message"][0]["loc"] == ["body", "url"]


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_400_invalid_events(
    lambda_context, api_event_factory, api_service
):
    """
    Verifies that a POST request with invalid event types returns 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={
            "url": "https://hook.example.com",
            "events": ["invalid"],
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(response_body["message"]) > 0
    assert response_body["message"][0]["type"] == "enum"


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    stub_webhook_tags,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests return list of webhooks.
    GET also validates response body contains webhook data.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            },
            {
                "webhook": {
                    **stub_webhook_tags,
                    "tags": {
                        k: json.dumps(v) for k, v in stub_webhook_tags["tags"].items()
                    },
                    "id": webhook_ids[1],
                    "status": "created",
                }
            },
        ]
    }
    event = api_event_factory(method, "/service/webhooks")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 2
        assert {
            **stub_webhook_basic,
            "id": webhook_ids[0],
            "status": "created",
        } in response_body
        assert {
            **stub_webhook_tags,
            "id": webhook_ids[1],
            "status": "created",
        } in response_body


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_tag_name(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_tags,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with tag filter return filtered webhooks.
    GET also validates response body contains filtered webhook data.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_tags,
                    "tags": {
                        k: json.dumps(v) for k, v in stub_webhook_tags["tags"].items()
                    },
                    "id": webhook_ids[1],
                    "status": "created",
                }
            }
        ]
    }
    event = api_event_factory(
        method, "/service/webhooks", query_params={"tag.auth_classes": "news"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 1
        assert {
            **stub_webhook_tags,
            "id": webhook_ids[1],
            "status": "created",
        } in response_body


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_tag_name_not_found(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with non-matching tag return no results.
    GET also validates response body is empty.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}
    event = api_event_factory(
        method, "/service/webhooks", query_params={"tag.auth_classes": "dummy"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 0


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_tag_exists_name_true(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_tags,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with tag_exists=true return webhooks with that tag.
    GET also validates response body contains webhooks with the tag.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_tags,
                    "tags": {
                        k: json.dumps(v) for k, v in stub_webhook_tags["tags"].items()
                    },
                    "id": webhook_ids[1],
                    "status": "created",
                }
            }
        ]
    }
    event = api_event_factory(
        method, "/service/webhooks", query_params={"tag_exists.auth_classes": "true"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 1
        assert {
            **stub_webhook_tags,
            "id": webhook_ids[1],
            "status": "created",
        } in response_body


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_tag_exists_name_false(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with tag_exists=false return webhooks without that tag.
    GET also validates response body contains webhooks without the tag.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            },
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[2],
                    "status": "created",
                }
            },
        ]
    }
    event = api_event_factory(
        method, "/service/webhooks", query_params={"tag_exists.auth_classes": "false"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 2
        assert {
            **stub_webhook_basic,
            "id": webhook_ids[0],
            "status": "created",
        } in response_body


@pytest.mark.parametrize(
    "method",
    ["HEAD", "GET"],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_400_tag_exists_name_bad(
    lambda_context, api_event_factory, api_service, method
):
    """
    Verifies that HEAD/GET requests with invalid tag_exists parameter return 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(
        method, "/service/webhooks", query_params={"tag_exists.auth_classes": "bad"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(response_body["message"]) > 0
    assert response_body["message"][0]["type"] == "bool_parsing"


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_limit(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with limit parameter return paginated results.
    GET also validates response body and pagination headers.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            }
        ]
    }
    event = api_event_factory(method, "/service/webhooks", query_params={"limit": "1"})

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert "Link" in response_headers
        assert "X-Paging-Limit" in response_headers
        assert "X-Paging-NextKey" in response_headers
        assert "X-Paging-Count" in response_headers
        assert "X-Paging-Reverse-Order" in response_headers
        assert len(response_body) == 1


@pytest.mark.parametrize(
    "reverse_order,expected_direction,expected_header",
    [
        (None, "ASC", "False"),
        ("true", "DESC", "True"),
    ],
)
# pylint: disable=redefined-outer-name, too-many-arguments
def test_List_Webhook_URLs_GET_200_reverse_order(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    reverse_order,
    expected_direction,
    expected_header,
):
    """
    Verifies Webhooks are ordered by url (ascending by default, descending when
    reverse_order is set) and that the X-Paging-Reverse-Order header reflects it.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            }
        ]
    }
    query_params = {"reverse_order": reverse_order} if reverse_order else None
    event = api_event_factory("GET", "/service/webhooks", query_params=query_params)

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    response_headers = response["multiValueHeaders"]
    assert response_headers.get("X-Paging-Reverse-Order")[0] == expected_header
    query = mock_neptune_client.execute_open_cypher_query.call_args.kwargs[
        "openCypherQuery"
    ]
    # NULL-group direction depends only on reverse_order (nulls last by default,
    # first when reversed); url and id follow the value direction.
    assert (
        f"ORDER BY CASE WHEN webhook.url IS NULL THEN 1 ELSE 0 END {expected_direction}, "
        f"CASE WHEN webhook.url IS NULL THEN '' ELSE webhook.url END {expected_direction}, "
        "webhook.id" in query
    )


@pytest.mark.parametrize(
    "method",
    ["HEAD", "GET"],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_400_limit_bad(
    lambda_context, api_event_factory, api_service, method
):
    """
    Verifies that HEAD/GET requests with invalid limit parameter return 400 Bad Request.
    """
    # Arrange
    event = api_event_factory(method, "/service/webhooks", query_params={"limit": "a"})

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(response_body["message"]) > 0
    assert response_body["message"][0]["type"] == "int_parsing"


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_List_Webhook_URLs_200_page(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    stub_webhook_tags,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests with page parameter return results.
    GET also validates response body contains paginated results.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            },
            {
                "webhook": {
                    **stub_webhook_tags,
                    "tags": {
                        k: json.dumps(v) for k, v in stub_webhook_tags["tags"].items()
                    },
                    "id": webhook_ids[1],
                    "status": "created",
                }
            },
        ]
    }
    event = api_event_factory(method, "/service/webhooks", query_params={"page": "1"})

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert len(response_body) == 2


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_Webhook_Details_200(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
    method,
    check_body,
):
    """
    Verifies that HEAD/GET requests for webhook details return 200 OK.
    GET also validates response body contains webhook data.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [
            {
                "webhook": {
                    **stub_webhook_basic,
                    "id": webhook_ids[0],
                    "status": "created",
                }
            }
        ]
    }
    event = api_event_factory(method, f"/service/webhooks/{webhook_ids[0]}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert {
            **stub_webhook_basic,
            "id": webhook_ids[0],
            "status": "created",
        } == response_body
    else:
        response_headers = response["multiValueHeaders"]
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert response["body"] == "null"


@pytest.mark.parametrize(
    "method",
    ["HEAD", "GET"],
)
# pylint: disable=redefined-outer-name
def test_Webhook_Details_404_bad_id(
    lambda_context, api_event_factory, api_service, method
):
    """
    Verifies that HEAD/GET requests with a malformed webhook ID return 404 Not Found.
    """
    # Arrange
    event = api_event_factory(method, "/service/webhooks/bad-id")

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body["message"] == "The requested ID in the path is invalid."


@pytest.mark.parametrize(
    "method",
    ["HEAD", "GET"],
)
# pylint: disable=redefined-outer-name
def test_Webhook_Details_404(
    lambda_context, api_event_factory, api_service, mock_neptune_client, method
):
    """
    Verifies that HEAD/GET requests for non-existent webhook return 404 Not Found.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}
    event = api_event_factory(method, f"/service/webhooks/{ID_404}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        response_body.get("message")
        == "The requested Webhook ID in the path is invalid."
    )


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_PUT_201_update(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
):
    """
    Verifies that a PUT request updates a webhook and returns 201 Created.
    """
    # Arrange
    webhook = {
        **stub_webhook_basic,
        "events": ["flows/created", "flows/updated"],
        "id": webhook_ids[0],
        "status": "created",
    }

    # Mock Neptune to return the updated webhook
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [{"webhook": webhook}]
    }

    event = api_event_factory(
        "PUT",
        f"/service/webhooks/{webhook_ids[0]}",
        json_body={**webhook, "api_key_value": "Bearer dummytokenvalue"},
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert webhook == response_body


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_PUT_400_update(
    lambda_context, api_event_factory, api_service, stub_webhook_basic
):
    """
    Verifies that a PUT request with invalid webhook ID returns 400 Bad Request.
    """
    # Arrange
    webhook = {**stub_webhook_basic, "id": "bad-id"}
    event = api_event_factory("PUT", "/service/webhooks/bad-id", json_body=webhook)

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(response_body["message"]) > 0
    assert response_body["message"][0]["type"] == "string_pattern_mismatch"


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_PUT_404_update(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    stub_webhook_basic,
):
    """
    Verifies that a PUT request for non-existent webhook returns 404 Not Found.
    """
    # Arrange
    mock_neptune_client.execute_open_cypher_query.return_value = {"results": []}
    webhook = {**stub_webhook_basic, "id": ID_404, "status": "created"}
    event = api_event_factory("PUT", f"/service/webhooks/{ID_404}", json_body=webhook)

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert (
        "The requested Webhook ID in the path is invalid." == response_body["message"]
    )


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_PUT_400_update_missing_fields(
    lambda_context, api_event_factory, api_service, webhook_ids
):
    """
    Verifies that a PUT request with missing required fields returns 400 Bad Request.
    """
    # Arrange
    missing_fields = {"url", "id", "events", "status"}
    event = api_event_factory(
        "PUT", f"/service/webhooks/{webhook_ids[0]}", json_body={}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert isinstance(response_body["message"], list)
    assert len(missing_fields) == len(response_body["message"])
    assert ["missing"] * len(missing_fields) == [
        msg["type"] for msg in response_body["message"]
    ]
    assert missing_fields == set(msg["loc"][1] for msg in response_body["message"])


# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_DELETE_204(
    lambda_context,
    api_event_factory,
    api_service,
    mock_neptune_client,
    webhook_ids,
    stub_webhook_basic,
):
    """
    Verifies that a DELETE request deletes webhooks and returns 204 No Content.
    """
    # Arrange
    webhook = {
        **stub_webhook_basic,
        "id": webhook_ids[0],
        "status": "created",
    }
    mock_neptune_client.execute_open_cypher_query.return_value = {
        "results": [{"webhook": webhook}]
    }
    event = api_event_factory("DELETE", f"/service/webhooks/{webhook_ids[0]}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.NO_CONTENT.value
    assert response_headers.get("Content-Type")[0] == "application/json"
    assert response_body is None


@pytest.mark.parametrize(
    "method,check_body",
    [
        ("HEAD", False),
        ("GET", True),
    ],
)
# pylint: disable=redefined-outer-name
def test_Service_StorageBackends(
    lambda_context, api_event_factory, api_service, method, check_body
):
    """
    Verifies that HEAD/GET requests for storage backends return 200 OK.
    GET also validates response body contains storage backend list.
    """
    # Arrange
    event = api_event_factory(method, "/service/storage-backends")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value

    if check_body:
        response_headers = response["multiValueHeaders"]
        response_body = json.loads(response["body"])
        assert response_headers.get("Content-Type")[0] == "application/json"
        assert "X-Paging-Count" in response_headers
        assert "X-Paging-Reverse-Order" in response_headers
        assert isinstance(response_body, list)
        assert len(response_body) == 2
        for backend in response_body:
            assert backend.get("id") is not None
            assert backend.get("label") is not None
            assert backend.get("provider") is not None
            assert backend.get("region") is not None
            assert backend.get("store_product") is not None
            assert backend.get("store_type") is not None


@pytest.mark.parametrize(
    "reverse_order,expected_header",
    [
        (None, "False"),
        ("true", "True"),
    ],
)
# pylint: disable=redefined-outer-name
def test_Service_StorageBackends_reverse_order(
    lambda_context, api_event_factory, api_service, reverse_order, expected_header
):
    """
    Verifies Storage Backends are sorted alphabetically by label (reversed when
    reverse_order is set) and that X-Paging-Reverse-Order reflects the request.
    """
    # Arrange
    query_params = {"reverse_order": reverse_order} if reverse_order else None
    event = api_event_factory(
        "GET", "/service/storage-backends", query_params=query_params
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    response_headers = response["multiValueHeaders"]
    response_body = json.loads(response["body"])
    assert response_headers.get("X-Paging-Reverse-Order")[0] == expected_header
    labels = [backend["label"] for backend in response_body]
    assert labels == sorted(labels, reverse=reverse_order is not None)


@pytest.mark.parametrize(
    "query_params,expected_ids",
    [
        # tag value: whole-value match, one backend each
        ({"tag.tier": "gold"}, {DEFAULT_STORAGE_ID}),
        ({"tag.tier": "silver"}, {ALTERNATIVE_STORAGE_ID}),
        # comma-separated list is OR, so it spans both
        ({"tag.tier": "gold,silver"}, {DEFAULT_STORAGE_ID, ALTERNATIVE_STORAGE_ID}),
        # array-valued tag matches on a member
        ({"tag.env": "shared"}, {DEFAULT_STORAGE_ID}),
        # match is a whole value, never a substring
        ({"tag.tier": "gol"}, set()),
        # no backend carries this value
        ({"tag.tier": "bronze"}, set()),
        # existence separates the env-tagged backend from the other
        ({"tag_exists.env": "true"}, {DEFAULT_STORAGE_ID}),
        ({"tag_exists.env": "false"}, {ALTERNATIVE_STORAGE_ID}),
    ],
)
# pylint: disable=redefined-outer-name
def test_Service_StorageBackends_GET_200_tag_filter(
    lambda_context, api_event_factory, api_service, query_params, expected_ids
):
    """tag.{name} / tag_exists.{name} filter Storage Backends on their DynamoDB tags."""
    # Arrange
    event = api_event_factory(
        "GET", "/service/storage-backends", query_params=query_params
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    response_body = json.loads(response["body"])
    assert {backend["id"] for backend in response_body} == expected_ids
    # X-Paging-Count reflects the filtered result, not the whole set
    assert response["multiValueHeaders"]["X-Paging-Count"][0] == str(len(expected_ids))


# pylint: disable=redefined-outer-name
def test_Service_StorageBackends_HEAD_200_tag_filter(
    lambda_context, api_event_factory, api_service
):
    """HEAD reports the filtered count in X-Paging-Count with no body."""
    # Arrange
    event = api_event_factory(
        "HEAD", "/service/storage-backends", query_params={"tag.tier": "gold"}
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.OK.value
    assert response["multiValueHeaders"]["X-Paging-Count"][0] == "1"


# pylint: disable=redefined-outer-name
def test_Service_StorageBackends_GET_400_bad_tag_exists(
    lambda_context, api_event_factory, api_service
):
    """A non-boolean tag_exists value is a 400."""
    # Arrange
    event = api_event_factory(
        "GET",
        "/service/storage-backends",
        query_params={"tag_exists.env": "notabool"},
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value


# pylint: disable=redefined-outer-name,unused-argument
def test_Create_Profile_POST_400_video_without_frame_rate(
    lambda_context, api_event_factory, api_service, mock_neptune_client
):
    """
    Verifies that a video Profile without frame_rate (and without vfr) is
    rejected, applying the same rule as video Flows.
    """
    # Arrange
    profile_id = str(uuid.uuid4())
    event = api_event_factory(
        "POST",
        f"/service/profiles/{profile_id}",
        json_body={
            "id": profile_id,
            "flow_metadata": {
                "format": "urn:x-nmos:format:video",
                "codec": "video/h264",
                "container": "video/mp2t",
                "essence_parameters": {"frame_width": 1280, "frame_height": 720},
            },
        },
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert "frame_rate MUST be set" in response_body["message"]


# pylint: disable=redefined-outer-name
def test_Delete_Profile_DELETE_204(
    lambda_context, api_event_factory, api_service, neptune_replies
):
    """
    Verifies that a Profile no Flow references is deleted with its child nodes
    and the request returns 204 No Content.
    """
    # Arrange
    profile_id = str(uuid.uuid4())
    # Replies: the Profile exists, no Flow references it, then the delete.
    queries = neptune_replies([{"n.id": profile_id}], [], [])
    event = api_event_factory("DELETE", f"/service/profiles/{profile_id}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.NO_CONTENT.value
    assert json.loads(response["body"]) is None
    assert len(queries) == 3
    assert f'{{profile_id : "{profile_id}"}}' in queries[1]
    assert "DETACH DELETE profile DETACH DELETE fm DELETE e DELETE t" in queries[2]


# pylint: disable=redefined-outer-name
def test_Delete_Profile_DELETE_409_in_use(
    lambda_context, api_event_factory, api_service, neptune_replies
):
    """
    Verifies that a Profile referenced by a Flow is not deleted and the request
    returns 409 Conflict.
    """
    # Arrange
    profile_id = str(uuid.uuid4())
    # Replies: the Profile exists, then a Flow that references it.
    queries = neptune_replies([{"n.id": profile_id}], [{"f.id": str(uuid.uuid4())}])
    event = api_event_factory("DELETE", f"/service/profiles/{profile_id}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.CONFLICT.value
    assert "in use by one or more Flows" in response_body["message"]
    assert len(queries) == 2  # no delete query was run


# pylint: disable=redefined-outer-name
def test_Delete_Profile_DELETE_404(
    lambda_context, api_event_factory, api_service, neptune_replies
):
    """
    Verifies that deleting a Profile that does not exist returns 404 Not Found.
    """
    # Arrange
    queries = neptune_replies([])
    event = api_event_factory("DELETE", f"/service/profiles/{ID_404}")

    # Act
    response = api_service.lambda_handler(event, lambda_context)

    # Assert
    assert response["statusCode"] == HTTPStatus.NOT_FOUND.value
    assert len(queries) == 1  # no in-use check or delete was run


UNDELIVERABLE_WEBHOOK_FIELDS = [
    ("url", "file:///etc/passwd", "string_pattern_mismatch"),
    ("url", "test-url", "string_pattern_mismatch"),
    ("url", "http://127.0.0.1:9001/\n", "string_pattern_mismatch"),
    ("api_key_value", "Bearer dummytokenvalue\n", "string_pattern_mismatch"),
    ("api_key_value", " Bearer dummytokenvalue", "string_pattern_mismatch"),
]


@pytest.mark.parametrize(("field", "value", "error_type"), UNDELIVERABLE_WEBHOOK_FIELDS)
# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_POST_400_undeliverable_fields(
    lambda_context,
    api_event_factory,
    api_service,
    stub_webhook_basic,
    field,
    value,
    error_type,
):
    """
    Verifies that a POST request is rejected with 400 when the url is not an
    absolute http(s) URL or the api_key_value is not a valid HTTP header value.
    """
    # Arrange
    event = api_event_factory(
        "POST",
        "/service/webhooks",
        json_body={**stub_webhook_basic, field: value},
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert [(error["loc"], error["type"]) for error in response_body["message"]] == [
        (["body", field], error_type)
    ]


@pytest.mark.parametrize(("field", "value", "error_type"), UNDELIVERABLE_WEBHOOK_FIELDS)
# pylint: disable=redefined-outer-name
def test_Register_Webhook_URL_PUT_400_undeliverable_fields(
    lambda_context,
    api_event_factory,
    api_service,
    webhook_ids,
    stub_webhook_basic,
    field,
    value,
    error_type,
):
    """
    Verifies that a PUT request is rejected with 400 when the url is not an
    absolute http(s) URL or the api_key_value is not a valid HTTP header value.
    """
    # Arrange
    webhook = {
        **stub_webhook_basic,
        "id": webhook_ids[0],
        "status": "created",
        field: value,
    }
    event = api_event_factory(
        "PUT", f"/service/webhooks/{webhook_ids[0]}", json_body=webhook
    )

    # Act
    response = api_service.lambda_handler(event, lambda_context)
    response_body = json.loads(response["body"])

    # Assert
    assert response["statusCode"] == HTTPStatus.BAD_REQUEST.value
    assert [(error["loc"], error["type"]) for error in response_body["message"]] == [
        (["body", field], error_type)
    ]
