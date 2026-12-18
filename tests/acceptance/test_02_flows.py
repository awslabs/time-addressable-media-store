# pylint: disable=too-many-lines
from urllib.parse import quote

import pytest
import requests

# pylint: disable=no-name-in-module
from conftest import (
    ID_404,
    assert_equal_unordered,
    assert_headers_present,
    assert_json_response,
    assert_stable_sorted_listing,
    remove_dynamic_props,
    remove_fields,
)

pytestmark = [
    pytest.mark.acceptance,
]

# Contains "/" so the tag name must be percent-encoded in a path
ENCODED_TAG_NAME = "pytest/encoded"


@pytest.mark.parametrize(
    "path, verb",
    [
        ("/flows", "GET"),
        ("/flows", "HEAD"),
        ("/flows/{flowId}", "DELETE"),
        ("/flows/{flowId}", "GET"),
        ("/flows/{flowId}", "HEAD"),
        ("/flows/{flowId}", "PUT"),
        ("/flows/{flowId}/description", "DELETE"),
        ("/flows/{flowId}/description", "GET"),
        ("/flows/{flowId}/description", "HEAD"),
        ("/flows/{flowId}/description", "PUT"),
        ("/flows/{flowId}/label", "DELETE"),
        ("/flows/{flowId}/label", "GET"),
        ("/flows/{flowId}/label", "HEAD"),
        ("/flows/{flowId}/label", "PUT"),
        ("/flows/{flowId}/flow_collection", "DELETE"),
        ("/flows/{flowId}/flow_collection", "GET"),
        ("/flows/{flowId}/flow_collection", "HEAD"),
        ("/flows/{flowId}/flow_collection", "PUT"),
        ("/flows/{flowId}/max_bit_rate", "DELETE"),
        ("/flows/{flowId}/max_bit_rate", "GET"),
        ("/flows/{flowId}/max_bit_rate", "HEAD"),
        ("/flows/{flowId}/max_bit_rate", "PUT"),
        ("/flows/{flowId}/avg_bit_rate", "DELETE"),
        ("/flows/{flowId}/avg_bit_rate", "GET"),
        ("/flows/{flowId}/avg_bit_rate", "HEAD"),
        ("/flows/{flowId}/avg_bit_rate", "PUT"),
        ("/flows/{flowId}/read_only", "GET"),
        ("/flows/{flowId}/read_only", "HEAD"),
        ("/flows/{flowId}/read_only", "PUT"),
        ("/flows/{flowId}/tags", "GET"),
        ("/flows/{flowId}/tags", "HEAD"),
        ("/flows/{flowId}/tags/{name}", "DELETE"),
        ("/flows/{flowId}/tags/{name}", "GET"),
        ("/flows/{flowId}/tags/{name}", "HEAD"),
        ("/flows/{flowId}/tags/{name}", "PUT"),
        ("/flows/{flowId}/segments", "DELETE"),
        ("/flows/{flowId}/segments", "GET"),
        ("/flows/{flowId}/segments", "HEAD"),
        ("/flows/{flowId}/segments", "POST"),
        ("/flows/{flowId}/storage", "POST"),
        ("/flows/{flowId}/status", "DELETE"),
        ("/flows/{flowId}/status", "GET"),
        ("/flows/{flowId}/status", "HEAD"),
        ("/flows/{flowId}/status", "PUT"),
    ],
)
def test_auth_401(verb, path, api_endpoint):
    # Arrange
    url = f"{api_endpoint}{path}"
    # Act
    response = requests.request(
        verb,
        url=url,
        timeout=30,
    )
    # Assert
    assert_json_response(response, 401)


def test_Create_or_Replace_Flow_PUT_201_VIDEO(
    api_client_cognito,
    stub_video_flow,
    expect_webhooks,
    stub_video_source,
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_video_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = remove_dynamic_props(response.json())
    assert_equal_unordered(
        remove_fields(stub_video_flow, "collected_by"), response_json
    )
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_video_source, "collected_by")},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": remove_fields(stub_video_flow, "collected_by")},
        },
    )


def test_Create_or_Replace_Flow_PUT_201_AUDIO(
    api_client_cognito,
    stub_audio_flow,
    expect_webhooks,
    stub_audio_source,
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_audio_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    for prop in ["created_by", "created", "metadata_version"]:
        assert prop in response_json
        del response_json[prop]
    assert_equal_unordered(
        remove_fields(stub_audio_flow, "collected_by"), response_json
    )
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_audio_source, "collected_by")},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": remove_fields(stub_audio_flow, "collected_by")},
        },
    )


def test_Create_or_Replace_Flow_PUT_201_DATA(
    api_client_cognito,
    stub_data_flow,
    expect_webhooks,
    stub_data_source,
):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_data_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    for prop in ["created_by", "created", "metadata_version"]:
        assert prop in response_json
        del response_json[prop]
    assert_equal_unordered(remove_fields(stub_data_flow, "collected_by"), response_json)
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_data_source, "collected_by")},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": remove_fields(stub_data_flow, "collected_by")},
        },
    )


def test_Create_or_Replace_Flow_PUT_201_IMAGE(
    api_client_cognito,
    stub_image_flow,
    expect_webhooks,
    stub_image_source,
):
    # Arrange
    path = f"/flows/{stub_image_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_image_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    for prop in ["created_by", "created", "metadata_version"]:
        assert prop in response_json
        del response_json[prop]
    assert_equal_unordered(
        remove_fields(stub_image_flow, "collected_by"), response_json
    )
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_image_source, "collected_by")},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": remove_fields(stub_image_flow, "collected_by")},
        },
    )


def test_Create_or_Replace_Flow_PUT_201_MULTI(
    api_client_cognito,
    stub_multi_flow,
    stub_multi_source,
    expect_webhooks,
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_multi_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    for prop in ["created_by", "created", "metadata_version"]:
        assert prop in response_json
        del response_json[prop]
    assert_equal_unordered(stub_multi_flow, response_json)
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_multi_source, "source_collection")},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": stub_multi_flow},
        },
    )


def test_Create_or_Replace_Flow_PUT_201_INIT(
    api_client_cognito,
    stub_init_flow,
    expect_webhooks,
    stub_init_source,
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_init_flow,
    )
    # Assert
    assert_json_response(response, 201)
    response_json = remove_dynamic_props(response.json())
    assert_equal_unordered(stub_init_flow, response_json)
    expect_webhooks(
        {
            "event_type": "sources/created",
            "event": {"source": remove_fields(stub_init_source)},
        },
        {
            "event_type": "flows/created",
            "event": {"flow": remove_fields(stub_init_flow)},
        },
    )


def test_Create_or_Replace_Flow_PUT_204(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_multi_flow,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": stub_multi_flow},
        },
    )


def test_Create_or_Replace_Flow_PUT_204_metadata_version(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    """A client-supplied metadata_version is kept unless it matches the existing
    one; a PUT without one, or with the existing one, gets a new version"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"

    def put_and_get_version(body):
        response = api_client_cognito.request("PUT", path, json=body)
        assert_json_response(response, 204, empty_body=True)
        return api_client_cognito.request("GET", path).json()["metadata_version"]

    # Act
    client_version = put_and_get_version(
        {**stub_multi_flow, "metadata_version": "pytest-version"}
    )
    same_version = put_and_get_version(
        {**stub_multi_flow, "metadata_version": "pytest-version"}
    )
    empty_version = put_and_get_version({**stub_multi_flow, "metadata_version": ""})
    same_empty_version = put_and_get_version(
        {**stub_multi_flow, "metadata_version": ""}
    )
    omitted_version = put_and_get_version(stub_multi_flow)
    # Assert
    assert "pytest-version" == client_version
    assert same_version not in ("", "pytest-version")
    assert empty_version == ""
    assert same_empty_version not in ("", same_version)
    assert omitted_version not in ("", same_empty_version)
    expect_webhooks(
        "flows/updated",
        "flows/updated",
        "flows/updated",
        "flows/updated",
        "flows/updated",
    )


def test_Flow_Child_Endpoint_PUT_204_new_metadata_version(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    """Changing Flow metadata via a child endpoint issues a new metadata_version"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    tag_path = f"{path}/tags/pytest_version"
    before = api_client_cognito.request("GET", path).json()["metadata_version"]
    # Act
    put_response = api_client_cognito.request("PUT", tag_path, json="x")
    after_put = api_client_cognito.request("GET", path).json()["metadata_version"]
    delete_response = api_client_cognito.request("DELETE", tag_path)
    after_delete = api_client_cognito.request("GET", path).json()["metadata_version"]
    # Assert
    assert_json_response(put_response, 204, empty_body=True)
    assert_json_response(delete_response, 204, empty_body=True)
    assert len({before, after_put, after_delete}) == 3
    expect_webhooks("flows/updated", "flows/updated")


def test_Create_or_Replace_Flow_PUT_400(api_client_cognito):
    """Invalid body"""
    # Arrange
    flow_id = "10000000-0000-1000-8000-000000000004"
    path = f"/flows/{flow_id}"
    body = {
        "id": flow_id,
    }
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=body,
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Replace_Flow_PUT_403(api_client_cognito, stub_data_flow):
    """Attempt to update a flow that is marked as read-only"""
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_data_flow,
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Create_or_Replace_Flow_PUT_404(api_client_cognito, stub_multi_flow):
    """Flow Id in path does not match Flow Id in body"""
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_multi_flow,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow ID in the path is invalid." == response_json["message"]


def test_List_Flows_HEAD_200(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_codec(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"codec": "audio/aac"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_collected_by_ids(api_client_cognito, stub_multi_flow):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"collected_by_ids": stub_multi_flow["id"]}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_collected_by_ids_empty(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"collected_by_ids": ""})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_format(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"format": "urn:x-nmos:format:data"}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_frame_height(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"frame_height": "1080"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_frame_width(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"frame_width": "1920"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_init__segments(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"init_segments": "true"}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_label(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"label": "pytest"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_limit(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"limit": "2"})
    # Assert
    assert_json_response(response, 200, empty_body=True)
    assert_headers_present(
        response, "link", "x-paging-limit", "x-paging-nextkey", "x-paging-count"
    )


def test_List_Flows_HEAD_200_page(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"page": "1"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_source_id(api_client_cognito, stub_data_flow):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"source_id": stub_data_flow["source_id"]}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_status(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"status": "closed_complete"}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_tag_name(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"tag.test": "this"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_tag_exists_name(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"tag_exists.test": "false"},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_200_timerange(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_HEAD_400(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_codec(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"codec": "audio/aac", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_collected_by_ids(api_client_cognito, stub_multi_flow):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"collected_by_ids": stub_multi_flow["id"], "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_collected_by_ids_malformed(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"collected_by_ids": "not-a-uuid"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_format(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"format": "urn:x-nmos:format:data", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_frame_height(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"frame_height": "1080", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_frame_width(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"frame_width": "1920", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_init_segments(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"init_segments": "bad"})
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_label(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"label": "pytest", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_limit(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"limit": "2", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_page(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"page": "1", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_source_id(api_client_cognito, stub_data_flow):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"source_id": stub_data_flow["source_id"], "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_status(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"status": "invalid"})
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_tag_name(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"tag.test": "this", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_tag_exists_name(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"tag_exists.test": "false", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_HEAD_400_timerange(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"timerange": "()", "format": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flows_GET_200(
    api_client_cognito,
    stub_video_flow,
    stub_audio_flow,
    stub_data_flow,
    stub_image_flow,
    stub_multi_flow,
    stub_init_flow,
):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 6 == len(response_json)
    assert_equal_unordered(
        [
            stub_multi_flow,
            stub_video_flow,
            stub_audio_flow,
            stub_data_flow,
            stub_image_flow,
            stub_init_flow,
        ],
        response_json,
    )


@pytest.mark.parametrize("sort_by", ["metadata_updated", "created"])
@pytest.mark.parametrize("reverse_order", [False, True])
def test_List_Flows_GET_200_sorted_pages_are_stable(
    api_client_cognito, sort_by, reverse_order
):
    """Paging a sorted listing returns every Flow exactly once and in spec order,
    including when the sort key is unset on some Flows"""
    assert_stable_sorted_listing(
        api_client_cognito, "/flows", sort_by, reverse_order, expected_count=6
    )


def test_List_Flows_GET_200_codec(api_client_cognito, stub_audio_flow):
    """List flows with codec query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"codec": "audio/aac"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_audio_flow], response_json)


def test_List_Flows_GET_200_collected_by_ids(
    api_client_cognito,
    stub_multi_flow,
    stub_video_flow,
    stub_audio_flow,
    stub_data_flow,
    stub_image_flow,
):
    """List flows collected by the given Flow id"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"collected_by_ids": stub_multi_flow["id"]}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 4 == len(response_json)
    assert_equal_unordered(
        [stub_video_flow, stub_audio_flow, stub_data_flow, stub_image_flow],
        response_json,
    )


def test_List_Flows_GET_200_collected_by_ids_multiple(
    api_client_cognito,
    stub_multi_flow,
    stub_video_flow,
    stub_audio_flow,
    stub_data_flow,
    stub_image_flow,
):
    """List flows collected by any of the given Flow ids

    Multiple ids are OR-ed, so pairing the real collecting Flow with one that
    collects nothing must not narrow the result set.
    """
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"collected_by_ids": f"{stub_multi_flow['id']},{ID_404}"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 4 == len(response_json)
    assert_equal_unordered(
        [stub_video_flow, stub_audio_flow, stub_data_flow, stub_image_flow],
        response_json,
    )


def test_List_Flows_GET_200_collected_by_ids_empty(
    api_client_cognito, stub_multi_flow, stub_init_flow
):
    """List only flows that no other Flow collects

    An empty value is a filter, not an absent one: it must return the
    uncollected Flows rather than all six.
    """
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"collected_by_ids": ""})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 2 == len(response_json)
    assert_equal_unordered([stub_multi_flow, stub_init_flow], response_json)


def test_List_Flows_GET_200_format(api_client_cognito, stub_data_flow):
    """List flows with format query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"format": "urn:x-nmos:format:data"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_data_flow], response_json)


def test_List_Flows_GET_200_frame_height(
    api_client_cognito, stub_video_flow, stub_init_flow
):
    """List flows with frame_height query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"frame_height": "1080"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 2 == len(response_json)
    assert_equal_unordered([stub_video_flow, stub_init_flow], response_json)


def test_List_Flows_GET_200_frame_width(
    api_client_cognito, stub_video_flow, stub_init_flow
):
    """List flows with frame_width query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"frame_width": "1920"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 2 == len(response_json)
    assert_equal_unordered([stub_video_flow, stub_init_flow], response_json)


def test_List_Flows_GET_200_init_segments(api_client_cognito, stub_init_flow):
    """List flows with init_segments query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"init_segments": "true"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_init_flow], response_json)


def test_List_Flows_GET_200_label(api_client_cognito, stub_multi_flow):
    """List flows with label query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"label": "pytest"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_multi_flow], response_json)


def test_List_Flows_GET_200_limit(api_client_cognito):
    """List flows with limit query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"limit": "2"})
    # Assert
    assert_json_response(response, 200)
    assert_headers_present(
        response, "link", "x-paging-limit", "x-paging-nextkey", "x-paging-count"
    )
    response_json = response.json()
    assert 2 == len(response_json)


def test_List_Flows_GET_200_page(api_client_cognito):
    """List flows with page query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"page": "1"})
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 5 == len(response_json)


def test_List_Flows_GET_200_sort_by_label(api_client_cognito):
    """List flows sorted by label (ascending alphabetical by default)"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"sort_by": "label"})
    # Assert
    assert_json_response(response, 200)
    assert_headers_present(response, "x-paging-reverse-order")
    assert "False" == response.headers["X-Paging-Reverse-Order"]
    has_label = [flow.get("label") is not None for flow in response.json()]
    # label is optional; filtering absent labels preserves the relative order of
    # those present, so a correct ascending sort still holds for this subset.
    labels = [
        flow["label"] for flow in response.json() if flow.get("label") is not None
    ]
    assert labels == sorted(labels)
    # Flows with an unset label sort after those with one by default.
    assert has_label == sorted(has_label, reverse=True)


def test_List_Flows_GET_200_sort_by_label_reverse_order(api_client_cognito):
    """List flows sorted by label in reverse (descending alphabetical)"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"sort_by": "label", "reverse_order": "true"}
    )
    # Assert
    assert_json_response(response, 200)
    assert_headers_present(response, "x-paging-reverse-order")
    assert "True" == response.headers["X-Paging-Reverse-Order"]
    has_label = [flow.get("label") is not None for flow in response.json()]
    # label is optional; filtering absent labels preserves the relative order of
    # those present, so a correct descending sort still holds for this subset.
    labels = [
        flow["label"] for flow in response.json() if flow.get("label") is not None
    ]
    assert labels == sorted(labels, reverse=True)
    # Flows with an unset label sort before those with one when reversed.
    assert has_label == sorted(has_label)


def test_List_Flows_GET_200_sort_by_created(api_client_cognito):
    """List flows sorted by created (most recent first by default)"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"sort_by": "created"})
    # Assert
    assert_json_response(response, 200)
    created = [flow["created"] for flow in response.json()]
    assert created == sorted(created, reverse=True)


def test_List_Flows_GET_400_sort_by(api_client_cognito):
    """List flows with an invalid sort_by value returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"sort_by": "invalid"})
    # Assert
    assert_json_response(response, 400)


def test_List_Flows_GET_200_source_id(api_client_cognito, stub_data_flow):
    """List flows with source_id query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"source_id": stub_data_flow["source_id"]}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_data_flow], response_json)


def test_List_Flows_GET_200_status(api_client_cognito, stub_data_flow):
    """List flows with status query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"status": stub_data_flow["status"]}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_data_flow], response_json)


def test_List_Flows_GET_200_tag_name(api_client_cognito, stub_multi_flow):
    """List flows with tag.{name} query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"tag.test": "this"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_multi_flow], response_json)


def test_List_Flows_GET_200_tag_name_array(api_client_cognito, stub_multi_flow):
    """List flows with tag.{name} matching one member of an array-valued tag

    Tags are stored JSON-serialised and the filter matches the quote-wrapped
    value as a substring; this is the only tag filter test using an array value.
    "that" (a non-first member, unused by tag.test) proves genuine membership
    rather than a prefix match or a cross-tag coincidence.
    """
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"tag.test_list": "that"})
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert 1 == len(response_json)
    assert_equal_unordered([stub_multi_flow], response_json)


def test_List_Flows_GET_200_tag_exists_name(api_client_cognito):
    """List flows with tag_exists.{name} query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"tag_exists.test": "false"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 5 == len(response_json)


def test_List_Flows_GET_200_timerange(api_client_cognito):
    """List flows with timerange query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 6 == len(response_json)


def test_List_Flows_GET_400(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "bad"})
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_codec(api_client_cognito):
    """List flows with codec query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"codec": "audio/aac", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_collected_by_ids(api_client_cognito, stub_multi_flow):
    """List flows with collected_by_ids query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"collected_by_ids": stub_multi_flow["id"], "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_collected_by_ids_malformed(api_client_cognito):
    """List flows with a collected_by_ids value that is not a UUID list"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"collected_by_ids": "not-a-uuid"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_format(api_client_cognito):
    """List flows with format query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"format": "urn:x-nmos:format:data", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_frame_height(api_client_cognito):
    """List flows with frame_height query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"frame_height": "1080", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_frame_width(api_client_cognito):
    """List flows with frame_width query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"frame_width": "1920", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_init_segments(api_client_cognito):
    """List flows with an invalid init_segments value returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"init_segments": "bad"})
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_label(api_client_cognito):
    """List flows with label query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"label": "pytest", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_limit(api_client_cognito):
    """List flows with limit query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"limit": "2", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_page(api_client_cognito):
    """List flows with page query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"page": "1", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_source_id(api_client_cognito, stub_data_flow):
    """List flows with source_id query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"source_id": stub_data_flow["source_id"], "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_status(api_client_cognito):
    """List flows with an invalid status value returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"status": "invalid"})
    # Assert
    assert_json_response(response, 400)


def test_List_Flows_GET_400_tag_name(api_client_cognito):
    """List flows with tag.{name} query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"tag.test": "this", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_tag_exists_name(api_client_cognito):
    """List flows with tag_exists.{name} query and an invalid timerange returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"tag_exists.test": "false", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flows_GET_400_timerange(api_client_cognito):
    """List flows with timerange query and an invalid format returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"timerange": "()", "format": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Flow_Details_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Details_HEAD_200_include_timerange(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"include_timerange": "true"}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Details_HEAD_200_timerange(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Details_HEAD_400(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"timerange": "bad"})
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_Flow_Details_HEAD_400_include_timerange(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"include_timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_Flow_Details_HEAD_400_timerange(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"include_timerange": "true", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_Flow_Details_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Details_HEAD_404_include_timerange(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"include_timerange": "true"}
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Details_HEAD_404_timerange(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request("HEAD", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Details_GET_200(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert_equal_unordered(stub_data_flow, response_json)


def test_Flow_Details_GET_200_init_segments(api_client_cognito, stub_init_flow):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = remove_dynamic_props(response.json())
    assert "init_segments" in response_json["essence_parameters"]
    assert_equal_unordered(stub_init_flow, response_json)


def test_Flow_Details_GET_400(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "bad"})
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Flow_Details_GET_400_include_timerange(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"include_timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Flow_Details_GET_400_timerange(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"include_timerange": "true", "timerange": "bad"}
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Flow_Details_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Flow_Details_GET_404_include_timerange(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"include_timerange": "true"}
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Flow_Details_GET_404_timerange(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_List_Flow_Tags_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Tags_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Tags_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_multi_flow["tags"] == response_json


def test_List_Flow_Tags_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Flow_Tag_Value_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/flow_status"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Tag_Value_HEAD_404_bad_tag(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/does_not_exist"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Tag_Value_HEAD_404_bad_flow_id(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags/flow_status"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Tag_Value_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/flow_status"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_multi_flow["tags"]["flow_status"] == response_json


def test_Flow_Tag_Value_GET_404_bad_tag(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/does_not_exist"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow or tag does not exist." == response_json["message"]


def test_Flow_Tag_Value_GET_404_bad_flow_id(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags/flow_status"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow or tag does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Tag_PUT_204_create(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    tag_name = "pytest"
    tag_value = "test"
    path = f"/flows/{stub_multi_flow['id']}/tags/{tag_name}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=tag_value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_multi_flow["tags"][tag_name] = tag_value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": stub_multi_flow},
        },
    )


def test_Create_or_Update_Flow_Tag_PUT_204_update(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    tag_name = "test"
    tag_value = "something else"
    path = f"/flows/{stub_multi_flow['id']}/tags/{tag_name}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=tag_value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_multi_flow["tags"][tag_name] = tag_value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_multi_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Tag_PUT_204_encoded_name(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    """A tag name containing "/" is stored decoded when percent-encoded in the path"""
    # Arrange
    tag_value = "test"
    path = f"/flows/{stub_multi_flow['id']}/tags/{quote(ENCODED_TAG_NAME, safe='')}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=tag_value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_multi_flow["tags"][ENCODED_TAG_NAME] = tag_value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": stub_multi_flow},
        },
    )


def test_Flow_Tag_Value_GET_200_encoded_name(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/{quote(ENCODED_TAG_NAME, safe='')}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    assert "test" == response.json()


def test_List_Flows_GET_200_encoded_tag_name(api_client_cognito, stub_multi_flow):
    """The decoded tag name is the one matched by a tag.{name} filter"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={f"tag.{ENCODED_TAG_NAME}": "test"}
    )
    # Assert
    assert_json_response(response, 200)
    assert [stub_multi_flow["id"]] == [flow["id"] for flow in response.json()]


def test_Create_or_Update_Flow_Tag_PUT_400(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/pytest"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test this",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Tag_PUT_403(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/tags/pytest"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="test",
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Create_or_Update_Flow_Tag_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags/pytest"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="test",
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Delete_Flow_Tag_DELETE_204(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    tag_name = "pytest"
    path = f"/flows/{stub_multi_flow['id']}/tags/{tag_name}"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_multi_flow["tags"][tag_name]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_multi_flow,
            },
        },
    )


def test_Delete_Flow_Tag_DELETE_204_encoded_name(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/tags/{quote(ENCODED_TAG_NAME, safe='')}"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_multi_flow["tags"][ENCODED_TAG_NAME]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_multi_flow,
            },
        },
    )


def test_Delete_Flow_Tag_DELETE_403(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/tags/test"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Delete_Flow_Tag_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/tags/test"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Flow_Description_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Description_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/description"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Description_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_multi_flow["description"] == response_json


def test_Flow_Description_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/description"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Description_PUT_204_create(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    value = "pytest - audio"
    path = f"/flows/{stub_audio_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_audio_flow["description"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Description_PUT_204_update(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    value = "pytest"
    path = f"/flows/{stub_video_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="pytest",
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["description"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Description_PUT_400(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Description_PUT_403(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="test",
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Create_or_Update_Flow_Description_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/description"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="test",
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Delete_Flow_Description_DELETE_204(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_audio_flow["description"]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Delete_Flow_Description_DELETE_403(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/description"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Delete_Flow_Description_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/description"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Flow_Label_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Label_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/label"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Label_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_multi_flow["label"] == response_json


def test_Flow_Label_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/label"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Label_PUT_204_create(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    value = "pytest - audio"
    path = f"/flows/{stub_audio_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_audio_flow["label"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Label_PUT_204_update(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    value = "pytest"
    path = f"/flows/{stub_video_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["label"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Label_PUT_400(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Label_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/label"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="test",
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Delete_Flow_Label_DELETE_204(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/label"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_audio_flow["label"]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Delete_Flow_Label_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/label"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Flow_Flow_Collection_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Flow_Collection_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Flow_Collection_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert_equal_unordered(stub_multi_flow["flow_collection"], response_json)


def test_Flow_Flow_Collection_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Delete_Flow_Flow_Collection_DELETE_204(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": remove_fields(stub_multi_flow, "flow_collection")},
        },
    )


def test_Delete_Flow_Flow_Collection_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Create_or_Update_Flow_Flow_Collection_PUT_204_create(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_multi_flow["flow_collection"][0:1],
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": {
                    **stub_multi_flow,
                    "flow_collection": stub_multi_flow["flow_collection"][0:1],
                },
            },
        },
    )


def test_Create_or_Update_Flow_Flow_Collection_PUT_204_update(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=stub_multi_flow["flow_collection"],
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": stub_multi_flow},
        },
    )


# pylint: disable=too-many-arguments,too-many-positional-arguments
def test_Flow_Flow_Collection_ordering(
    api_client_cognito,
    stub_multi_flow,
    stub_multi_source,
    stub_video_flow,
    stub_audio_flow,
    stub_data_flow,
    stub_image_flow,
    expect_webhooks,
):
    """flow_collection is an ordered list: the order PUT is the order
    returned, on both the sub-resource and the whole Flow, and the derived
    source_collection follows the same order. Reverses then restores the
    fixture order so downstream tests are unaffected."""
    # Arrange
    fc_path = f"/flows/{stub_multi_flow['id']}/flow_collection"
    flow_to_source = {
        flow["id"]: flow["source_id"]
        for flow in (stub_video_flow, stub_audio_flow, stub_data_flow, stub_image_flow)
    }
    reversed_collection = list(reversed(stub_multi_flow["flow_collection"]))
    expected_flow_ids = [item["id"] for item in reversed_collection]
    expected_source_ids = [flow_to_source[flow_id] for flow_id in expected_flow_ids]

    # Act: PUT the collection in reversed order
    response = api_client_cognito.request("PUT", fc_path, json=reversed_collection)
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": {**stub_multi_flow, "flow_collection": reversed_collection}
            },
        },
    )
    # The sub-resource GET returns the collection in the reversed order.
    fc_response = api_client_cognito.request("GET", fc_path)
    assert_json_response(fc_response, 200)
    assert expected_flow_ids == [item["id"] for item in fc_response.json()]
    # The whole-Flow GET returns flow_collection in the same order.
    flow_response = api_client_cognito.request("GET", f"/flows/{stub_multi_flow['id']}")
    assert_json_response(flow_response, 200)
    assert expected_flow_ids == [
        item["id"] for item in flow_response.json()["flow_collection"]
    ]
    # The derived source_collection on the multi Source follows the same order.
    source_response = api_client_cognito.request(
        "GET", f"/sources/{stub_multi_source['id']}"
    )
    assert_json_response(source_response, 200)
    assert expected_source_ids == [
        item["id"] for item in source_response.json()["source_collection"]
    ]

    # Restore the fixture order for downstream tests.
    restore = api_client_cognito.request(
        "PUT", fc_path, json=stub_multi_flow["flow_collection"]
    )
    assert_json_response(restore, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {"flow": stub_multi_flow},
        },
    )


def test_Create_or_Update_Flow_Flow_Collection_PUT_400(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Flow_Collection_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/flow_collection"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=[],
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Flow_Max_Bit_Rate_HEAD_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Max_Bit_Rate_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Max_Bit_Rate_GET_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_video_flow["max_bit_rate"] == int(response_json)


def test_Flow_Max_Bit_Rate_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Max_Bit_Rate_PUT_204_create(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    value = 6000000
    path = f"/flows/{stub_audio_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_audio_flow["max_bit_rate"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Max_Bit_Rate_PUT_204_update(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    value = 6000000
    path = f"/flows/{stub_video_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["max_bit_rate"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Max_Bit_Rate_PUT_400(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Max_Bit_Rate_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=6000000,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Delete_Flow_Max_Bit_Rate_DELETE_204(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_audio_flow["max_bit_rate"]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Delete_Flow_Max_Bit_Rate_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/max_bit_rate"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Flow_Avg_Bit_Rate_HEAD_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Avg_Bit_Rate_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Avg_Bit_Rate_GET_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_video_flow["avg_bit_rate"] == int(response_json)


def test_Flow_Avg_Bit_Rate_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Avg_Bit_Rate_PUT_204_create(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    value = 6000000
    path = f"/flows/{stub_audio_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_audio_flow["avg_bit_rate"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Avg_Bit_Rate_PUT_204_update(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    value = 6000000
    path = f"/flows/{stub_video_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["avg_bit_rate"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Avg_Bit_Rate_PUT_400(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Avg_Bit_Rate_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=6000000,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Delete_Flow_Avg_Bit_Rate_DELETE_204(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_audio_flow["avg_bit_rate"]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Delete_Flow_Avg_Bit_Rate_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/avg_bit_rate"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


def test_Flow_Read_Only_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/read_only"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Read_Only_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/read_only"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Read_Only_GET_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/read_only"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert not response_json


def test_Flow_Read_Only_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/read_only"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Set_Flow_Read_Only_PUT_204_DATA(
    api_client_cognito, stub_data_flow, expect_webhooks
):
    # Arrange
    value = False
    path = f"/flows/{stub_data_flow['id']}/read_only"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_data_flow["read_only"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_data_flow,
            },
        },
    )


def test_Set_Flow_Read_Only_PUT_204_AUDIO(
    api_client_cognito, stub_audio_flow, expect_webhooks
):
    # Arrange
    value = True
    path = f"/flows/{stub_audio_flow['id']}/read_only"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_audio_flow["read_only"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_audio_flow,
            },
        },
    )


def test_Set_Flow_Read_Only_PUT_400(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/read_only"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="invalid",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Set_Flow_Read_Only_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/read_only"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=False,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Flow_Status_HEAD_200(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Flow_Status_HEAD_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/status"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Status_GET_200(api_client_cognito, stub_data_flow):
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert stub_data_flow["status"] == response_json


def test_Flow_Status_GET_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/status"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Create_or_Update_Flow_Status_PUT_204_create(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    value = "ingesting"
    path = f"/flows/{stub_video_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["status"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Status_PUT_204_update(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    # Updates the status set by the _create test; it is removed again by the
    # DELETE test so stub_data_flow stays the only Flow with a status.
    value = "awaiting_content"
    path = f"/flows/{stub_video_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json=value,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    stub_video_flow["status"] = value
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Create_or_Update_Flow_Status_PUT_400(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        data="test",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Status_PUT_400_invalid_status(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="not_a_status",
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_or_Update_Flow_Status_PUT_403(api_client_cognito, stub_audio_flow):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="ingesting",
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Create_or_Update_Flow_Status_PUT_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/status"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json="ingesting",
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Flow does not exist." == response_json["message"]


def test_Delete_Flow_Status_DELETE_204(
    api_client_cognito, stub_video_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    del stub_video_flow["status"]
    expect_webhooks(
        {
            "event_type": "flows/updated",
            "event": {
                "flow": stub_video_flow,
            },
        },
    )


def test_Delete_Flow_Status_DELETE_403(api_client_cognito, stub_audio_flow):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/status"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Delete_Flow_Status_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/status"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow ID in the path is invalid." == response_json["message"]


# ---- Flow creation from a Profile ----
# Builds a Flow from stub_profile (created in test_01), checks the AppNote0020
# link behaviours, then deletes the Flow and the Profile, leaving no residue for
# later tests. Webhooks are expected count-only to keep test_06's counts balanced.
NONEXISTENT_PROFILE_ID = "20000000-0000-1000-8000-00000000000a"


def test_Create_Flow_From_Profile_PUT_201(
    api_client_cognito, stub_profile, stub_profile_flow, expect_webhooks
):
    """A profile-only PUT body materialises the Profile's flow_metadata onto the Flow."""
    # Arrange
    path = f"/flows/{stub_profile_flow['id']}"
    # Act
    response = api_client_cognito.request("PUT", path, json=stub_profile_flow)
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    flow_metadata = stub_profile["flow_metadata"]
    assert stub_profile["id"] == response_json["profile_id"]
    assert flow_metadata["format"] == response_json["format"]
    assert flow_metadata["codec"] == response_json["codec"]
    assert flow_metadata["container"] == response_json["container"]
    assert_equal_unordered(
        flow_metadata["essence_parameters"], response_json["essence_parameters"]
    )
    expect_webhooks("sources/created", "flows/created")


def test_Delete_Profile_DELETE_409_in_use(api_client_cognito, stub_profile):
    """A Profile that a Flow references cannot be deleted."""
    # Arrange
    path = f"/service/profiles/{stub_profile['id']}"
    # Act
    response = api_client_cognito.request("DELETE", path)
    # Assert
    assert_json_response(response, 409)
    # The Profile is unchanged.
    get_response = api_client_cognito.request("GET", path)
    assert_json_response(get_response, 200)


def test_Create_Flow_From_Profile_PUT_400_nonexistent(api_client_cognito):
    """A profile_id that does not exist is a 400."""
    # Arrange
    flow_id = "10000000-0000-1000-8000-0000000000f1"
    path = f"/flows/{flow_id}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json={
            "id": flow_id,
            "source_id": "00000000-0000-1000-8000-0000000000f1",
            "profile_id": NONEXISTENT_PROFILE_ID,
        },
    )
    # Assert
    assert_json_response(response, 400)


def test_Create_Flow_From_Profile_PUT_400_mutual_exclusion(
    api_client_cognito, stub_profile
):
    """profile_id supplied together with technical metadata is a 400."""
    # Arrange
    flow_id = "10000000-0000-1000-8000-0000000000f2"
    path = f"/flows/{flow_id}"
    # Act
    response = api_client_cognito.request(
        "PUT",
        path,
        json={
            "id": flow_id,
            "source_id": "00000000-0000-1000-8000-0000000000f2",
            "profile_id": stub_profile["id"],
            "format": "urn:x-nmos:format:video",
            "codec": "video/h264",
            "essence_parameters": {
                "frame_rate": {"numerator": 25, "denominator": 1},
                "frame_width": 1920,
                "frame_height": 1080,
            },
        },
    )
    # Assert
    assert_json_response(response, 400)


# profile_id filter on /flows. Placed here because the profile-created
# Flow above is the only one linked to stub_profile until it is unlinked below.
def test_List_Flows_GET_200_profile_id(
    api_client_cognito, stub_profile, stub_profile_flow
):
    """List Flows filtered by profile_id returns the profile-linked Flow."""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"profile_id": stub_profile["id"]}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json)
    assert stub_profile_flow["id"] == response_json[0]["id"]
    assert stub_profile["id"] == response_json[0]["profile_id"]


def test_List_Flows_HEAD_200_profile_id(api_client_cognito, stub_profile):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"profile_id": stub_profile["id"]}
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flows_GET_400_profile_id(api_client_cognito):
    """List Flows with an invalid (non-UUID) profile_id returns 400"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"profile_id": "invalid"})
    # Assert
    assert_json_response(response, 400)


def test_List_Flows_HEAD_400_profile_id(api_client_cognito):
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request(
        "HEAD", path, params={"profile_id": "invalid"}
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_Flow_Avg_Bit_Rate_PUT_400_profile_linked(
    api_client_cognito, stub_profile_flow
):
    """avg_bit_rate is inherited from the Profile: PUT is 400 while linked."""
    # Arrange
    path = f"/flows/{stub_profile_flow['id']}/avg_bit_rate"
    # Act
    response = api_client_cognito.request("PUT", path, json=5000000)
    # Assert
    assert_json_response(response, 400)


def test_Flow_Max_Bit_Rate_PUT_204_profile_linked(
    api_client_cognito, stub_profile_flow, expect_webhooks
):
    """max_bit_rate is Flow-owned: PUT is allowed even while linked to a Profile."""
    # Arrange
    path = f"/flows/{stub_profile_flow['id']}/max_bit_rate"
    # Act
    response = api_client_cognito.request("PUT", path, json=6000000)
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks("flows/updated")


def test_Unlink_Flow_From_Profile_PUT_204(
    api_client_cognito, stub_profile, stub_profile_flow, expect_webhooks
):
    """Sending profile_id as an empty string unlinks the Flow (AppNote0020)."""
    # Arrange
    path = f"/flows/{stub_profile_flow['id']}"
    unlink_body = {
        "id": stub_profile_flow["id"],
        "source_id": stub_profile_flow["source_id"],
        **stub_profile["flow_metadata"],
        "profile_id": "",
    }
    # Act
    response = api_client_cognito.request("PUT", path, json=unlink_body)
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks("flows/updated")
    # The link is broken: profile_id is no longer present on the Flow.
    get_response = api_client_cognito.request("GET", path)
    assert_json_response(get_response, 200)
    assert "profile_id" not in get_response.json()


def test_Delete_Flow_From_Profile_DELETE_204(
    api_client_cognito, stub_profile_flow, expect_webhooks
):
    """Clean up the profile-created Flow (no segments -> synchronous delete)."""
    # Arrange
    path = f"/flows/{stub_profile_flow['id']}"
    # Act
    response = api_client_cognito.request("DELETE", path)
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks("flows/deleted", "sources/deleted")


def test_Delete_Profile_DELETE_204(api_client_cognito, stub_profile):
    """Once no Flow references the Profile it can be deleted."""
    # Arrange
    path = f"/service/profiles/{stub_profile['id']}"
    # Act
    response = api_client_cognito.request("DELETE", path)
    # Assert
    assert_json_response(response, 204, empty_body=True)
    get_response = api_client_cognito.request("GET", path)
    assert_json_response(get_response, 404)
