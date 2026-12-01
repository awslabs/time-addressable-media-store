# pylint: disable=too-many-lines
import base64
import json
from urllib.parse import quote

import pytest
import requests

# pylint: disable=no-name-in-module
from conftest import (
    ID_404,
    REGION,
    assert_equal_unordered,
    assert_headers_present,
    assert_json_response,
    create_storage_label,
    default_get_urls,
    is_presigned_url,
    remove_dynamic_props,
    with_uncontrolled_get_urls,
)

pytestmark = [
    pytest.mark.acceptance,
]

# Contains "/" and a literal "%2F" so the Object path must be percent-encoded
EXTERNAL_OBJECT_ID = "test/456/literal%2F.ts"
# A caller-chosen label for a get_url in this store's own bucket. The Storage
# Backend's label cannot be used, as the spec reserves it for controlled URLs.
SAME_STORE_LABEL = "same-store-uncontrolled"


@pytest.mark.parametrize(
    "path, verb",
    [
        ("/objects/{objectId}", "GET"),
        ("/objects/{objectId}", "HEAD"),
        ("/objects/{objectId}/instances", "POST"),
        ("/objects/{objectId}/instances", "DELETE"),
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


def test_Allocate_Flow_Storage_POST_201_default(
    api_client_cognito, media_objects, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    media_objects.extend(response_json["media_objects"])
    assert "media_objects" in response_json
    assert 100 == len(response_json["media_objects"])


def test_Allocate_Flow_Storage_POST_201_limit(
    api_client_cognito, media_objects, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 7},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    media_objects.extend(response_json["media_objects"])
    assert "media_objects" in response_json
    assert 7 == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "put_url" in record
        assert "url" in record["put_url"]
        assert "content-type" in record["put_url"]
        assert stub_video_flow["container"] == record["put_url"]["content-type"]
        # presigned defaults to True and is flagged in the response
        assert record.get("presigned") is True
        assert is_presigned_url(record["put_url"]["url"])


def test_Allocate_Flow_Storage_POST_201_object_ids(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"object_ids": ["test-1", "test-2"]},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    assert "media_objects" in response_json
    assert 2 == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "put_url" in record
        assert "url" in record["put_url"]
        assert "content-type" in record["put_url"]
        assert stub_video_flow["container"] == record["put_url"]["content-type"]


def test_Allocate_Flow_Storage_POST_201_content_type(
    api_client_cognito, init_objects, stub_init_flow
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/storage"
    limit = 2
    content_type = "text/plain"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": limit, "content_type": content_type},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    init_objects.extend(response_json["media_objects"])
    assert "media_objects" in response_json
    assert limit == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "put_url" in record
        assert "url" in record["put_url"]
        assert "content-type" in record["put_url"]
        assert content_type == record["put_url"]["content-type"]


def test_Allocate_Flow_Storage_POST_201_init_media_objects(
    api_client_cognito, init_media_objects, stub_init_flow
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/storage"
    limit = 3
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": limit},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    init_media_objects.extend(response_json["media_objects"])
    assert "media_objects" in response_json
    assert limit == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "put_url" in record
        assert "url" in record["put_url"]
        assert "content-type" in record["put_url"]
        assert stub_init_flow["container"] == record["put_url"]["content-type"]


def test_Allocate_Flow_Storage_POST_201_presigned_true(
    api_client_cognito, stub_video_flow
):
    """Explicitly requesting presigned put_urls returns signed URLs flagged
    with presigned: true."""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 3, "presigned": True},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    assert "media_objects" in response_json
    assert 3 == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "url" in record["put_url"]
        assert record.get("presigned") is True
        assert is_presigned_url(record["put_url"]["url"])


def test_Allocate_Flow_Storage_POST_201_presigned_false(
    api_client_cognito, stub_video_flow
):
    """Requesting non-presigned put_urls returns direct S3 URLs with no
    signing query parameters and no presigned flag."""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 3, "presigned": False},
    )
    # Assert
    assert_json_response(response, 201)
    response_json = response.json()
    assert "media_objects" in response_json
    assert 3 == len(response_json["media_objects"])
    for record in response_json["media_objects"]:
        assert "object_id" in record
        assert "url" in record["put_url"]
        assert stub_video_flow["container"] == record["put_url"]["content-type"]
        # Non-presigned URLs are not flagged and carry no signing query string
        assert "presigned" not in record
        assert not is_presigned_url(record["put_url"]["url"])
        assert "?" not in record["put_url"]["url"]


def test_Allocate_Flow_Storage_POST_400_request(api_client_cognito, stub_multi_flow):
    """Missing request body"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Allocate_Flow_Storage_POST_400_container(api_client_cognito, stub_data_flow):
    """Flow missing container"""
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 5},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. Invalid flow storage request JSON or the flow 'container' is not set. If object_ids supplied, some or all already exist."
        == response_json["message"]
    )


def test_Allocate_Flow_Storage_POST_403(api_client_cognito, stub_audio_flow):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 5},
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Allocate_Flow_Storage_POST_404(api_client_cognito):
    # Arrange
    path = f"/flows/{ID_404}/storage"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"limit": 5},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested flow does not exist." == response_json["message"]


def test_Presigned_PUT_URL_POST_200(media_objects):
    # Act
    for record in media_objects[:-1]:
        put_file = requests.put(
            record["put_url"]["url"],
            headers={"Content-Type": record["put_url"]["content-type"]},
            data="test file content",
            timeout=30,
        )
        # Assert
        assert 200 == put_file.status_code


def test_Presigned_PUT_URL_POST_200_init_segments(init_objects):
    # Act
    for record in init_objects:
        put_file = requests.put(
            record["put_url"]["url"],
            headers={"Content-Type": record["put_url"]["content-type"]},
            data="test file content",
            timeout=30,
        )
        # Assert
        assert 200 == put_file.status_code


def test_Presigned_PUT_URL_POST_200_init_media_segments(init_media_objects):
    # Act
    for record in init_media_objects:
        put_file = requests.put(
            record["put_url"]["url"],
            headers={"Content-Type": record["put_url"]["content-type"]},
            data="test file content",
            timeout=30,
        )
        # Assert
        assert 200 == put_file.status_code


def test_Create_Flow_Segment_POST_201_VIDEO_media_objects(
    api_client_cognito, media_objects, stub_video_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    for n, record in enumerate(media_objects[:-2]):
        response = api_client_cognito.request(
            "POST",
            path,
            json={"object_id": record["object_id"], "timerange": f"[{n}:0_{n + 1}:0)"},
        )
        # Assert
        assert_json_response(response, 201)
    expect_webhooks(
        *[
            expectation
            for n, record in enumerate(media_objects[:-2])
            for expectation in [
                (
                    {
                        "event_type": "flows/updated",
                        "event": {
                            "flow": stub_video_flow,
                        },
                    },
                    ["event.flow.segments_updated"],
                ),
                (
                    {
                        "event_type": "flows/segments_added",
                        "event": {
                            "flow_id": stub_video_flow["id"],
                            "segments": [
                                {
                                    "object_id": record["object_id"],
                                    "timerange": f"[{n}:0_{n + 1}:0)",
                                    "get_urls": default_get_urls(),
                                }
                            ],
                        },
                    },
                    ["event.segments[].get_urls[].url"],
                ),
            ]
        ]
    )


def test_Create_Flow_Segment_POST_201_MULTI(
    api_client_cognito, media_objects, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[0]["object_id"],
            "timerange": "[0:0_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_multi_flow["id"],
                    "segments": [
                        {
                            "object_id": media_objects[0]["object_id"],
                            "timerange": "[0:0_1:0)",
                            "get_urls": default_get_urls(),
                        }
                    ],
                },
            },
            ["event.segments[].get_urls[].url"],
        ),
    )


def test_Create_Flow_Segment_POST_201_negative(
    api_client_cognito, media_objects, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[5]["object_id"],
            "timerange": "[-60:0_-30:0)",
        },
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_multi_flow["id"],
                    "segments": [
                        {
                            "object_id": media_objects[5]["object_id"],
                            "timerange": "[-60:0_-30:0)",
                            "get_urls": default_get_urls(),
                        }
                    ],
                },
            },
            ["event.segments[].get_urls[].url"],
        ),
    )


def test_Create_Flow_Segment_POST_201_list_ok(
    api_client_cognito, media_objects, stub_multi_flow, expect_webhooks
):
    # Arrange
    segments = [
        (media_objects[6]["object_id"], "[1:0_2:0)"),
        (media_objects[7]["object_id"], "[2:0_3:0)"),
    ]
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=[
            {"object_id": object_id, "timerange": timerange}
            for object_id, timerange in segments
        ],
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        *[
            expectation
            for object_id, timerange in segments
            for expectation in [
                (
                    {
                        "event_type": "flows/updated",
                        "event": {
                            "flow": stub_multi_flow,
                        },
                    },
                    ["event.flow.segments_updated"],
                ),
                (
                    {
                        "event_type": "flows/segments_added",
                        "event": {
                            "flow_id": stub_multi_flow["id"],
                            "segments": [
                                {
                                    "object_id": object_id,
                                    "timerange": timerange,
                                    "get_urls": default_get_urls(),
                                }
                            ],
                        },
                    },
                    ["event.segments[].get_urls[].url"],
                ),
            ]
        ]
    )


def test_Create_Flow_Segment_POST_200_list_partial(
    api_client_cognito, media_objects, stub_multi_flow, expect_webhooks
):
    # Arrange
    segments = [
        (media_objects[8]["object_id"], "[2:0_3:0)"),
        (media_objects[9]["object_id"], "[3:0_4:0)"),
    ]
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=[
            {"object_id": object_id, "timerange": timerange}
            for object_id, timerange in segments
        ],
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json["failed_segments"])
    assert "BadRequestError" == response_json["failed_segments"][0]["error"]["type"]
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_multi_flow["id"],
                    "segments": [
                        {
                            "object_id": segments[1][0],
                            "timerange": segments[1][1],
                            "get_urls": default_get_urls(),
                        }
                    ],
                },
            },
            ["event.segments[].get_urls[].url"],
        ),
    )


def test_Create_Flow_Segment_POST_200_list_failed(
    api_client_cognito, media_objects, stub_multi_flow
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=[
            {
                "object_id": media_objects[8]["object_id"],
                "timerange": "[2:0_3:0)",
            },
            {
                "object_id": "does-not-exist",
                "timerange": "[4:0_5:0)",
            },
        ],
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 2 == len(response_json["failed_segments"])


def test_Create_Flow_Segment_POST_201_with_get_urls_same_store(
    api_client_cognito, stack, stub_multi_flow, expect_webhooks
):
    """A get_url in this store's own bucket is accepted as an uncontrolled URL
    under a caller-chosen label."""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    bucket_name = stack["outputs"]["MediaStorageBucket"]
    object_id = "test-123"
    segment = {
        "object_id": object_id,
        "timerange": "[4:0_5:0)",
        "get_urls": [
            {
                "label": SAME_STORE_LABEL,
                "url": f"https://{bucket_name}.s3.{REGION}.amazonaws.com/{object_id}",
            }
        ],
    }
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=segment,
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
        {
            "event_type": "flows/segments_added",
            "event": {
                "flow_id": stub_multi_flow["id"],
                "segments": [with_uncontrolled_get_urls(segment)],
            },
        },
    )


def test_Create_Flow_Segment_POST_400_with_get_urls_storage_backend_label(
    api_client_cognito, stack, stub_multi_flow
):
    """get_urls labels already used by a Storage Backend are rejected, as the
    spec requires, so caller-supplied URLs cannot pose as controlled storage."""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    bucket_name = stack["outputs"]["MediaStorageBucket"]
    object_id = "test-124"
    segment = {
        "object_id": object_id,
        "timerange": "[6:0_7:0)",
        "get_urls": [
            {
                "label": create_storage_label(),
                "url": f"https://{bucket_name}.s3.{REGION}.amazonaws.com/{object_id}",
            }
        ],
    }
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=segment,
    )
    # Assert
    assert_json_response(response, 400)
    assert (
        response.json()["message"]
        == "Bad request. A get_urls label is already in use by a storage backend."
    )


def test_Create_Flow_Segment_POST_201_with_get_urls_external(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    object_id = EXTERNAL_OBJECT_ID
    segment = {
        "object_id": object_id,
        "timerange": "[5:0_6:0)",
        "get_urls": [
            {
                "label": "something-external",
                "url": f"https://foo.bar/{object_id}",
            }
        ],
    }
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json=segment,
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
        {
            "event_type": "flows/segments_added",
            "event": {
                "flow_id": stub_multi_flow["id"],
                "segments": [with_uncontrolled_get_urls(segment)],
            },
        },
    )


def test_List_Flow_Segments_GET_200_with_get_urls_same_store(
    api_client_cognito, stub_multi_flow
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "object_id": "test-123",
            "accept_get_urls": SAME_STORE_LABEL,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json)


def test_List_Flow_Segments_GET_200_with_get_urls_external(
    api_client_cognito, stub_multi_flow
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "object_id": EXTERNAL_OBJECT_ID,
            "accept_get_urls": "something-external",
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json)


def test_Get_Media_Object_Information_GET_200_encoded_id(
    api_client_cognito, stub_multi_flow
):
    """An Object ID containing "/" and "%" is found when percent-encoded in the path"""
    # Arrange
    path = f"/objects/{quote(EXTERNAL_OBJECT_ID, safe='')}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert EXTERNAL_OBJECT_ID == response_json["id"]
    assert [stub_multi_flow["id"]] == response_json["referenced_by_flows"]


def test_Delete_Flow_Segment_DELETE_204_with_get_urls_same_store(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
        params={
            "object_id": "test-123",
        },
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/segments_deleted",
            "event": {"flow_id": stub_multi_flow["id"], "timerange": "[4:0_5:0)"},
        },
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
    )


def test_Delete_Flow_Segment_DELETE_204_with_get_urls_external(
    api_client_cognito, stub_multi_flow, expect_webhooks
):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
        params={
            "object_id": EXTERNAL_OBJECT_ID,
        },
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)
    expect_webhooks(
        {
            "event_type": "flows/segments_deleted",
            "event": {"flow_id": stub_multi_flow["id"], "timerange": "[5:0_6:0)"},
        },
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_multi_flow,
                },
            },
            ["event.flow.segments_updated"],
        ),
    )


def test_List_Flow_Segments_HEAD_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Segments_HEAD_200_accept_get_urls(
    api_client_cognito, stub_video_flow
):
    """List segments with accept_get_urls query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"accept_get_urls": ""},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)
    assert_headers_present(
        response,
        "link",
        "x-paging-count",
        "x-paging-nextkey",
        "x-paging-reverse-order",
        "x-paging-timerange",
    )


def test_List_Flow_Segments_HEAD_200_limit(api_client_cognito, stub_video_flow):
    """List segments with limit query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": 2},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)
    assert_headers_present(
        response,
        "link",
        "x-paging-count",
        "x-paging-nextkey",
        "x-paging-reverse-order",
        "x-paging-timerange",
    )


def test_List_Flow_Segments_HEAD_200_object_id(
    api_client_cognito, media_objects, stub_video_flow
):
    """List segments with object_id query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"object_id": media_objects[5]["object_id"]},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Segments_HEAD_200_page(api_client_cognito, stub_video_flow):
    """List segments with page query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"page": "200000000"},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Segments_HEAD_200_reverse_order(api_client_cognito, stub_video_flow):
    """List segments with reverse_order query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"reverse_order": "true"},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Segments_HEAD_200_timerange(api_client_cognito, stub_video_flow):
    """List segments with timerange query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"timerange": "[3:5_4:5)"},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_List_Flow_Segments_HEAD_400(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_accept_get_urls(
    api_client_cognito, stub_video_flow
):
    """List segments with accept_get_urls query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"accept_get_urls": "", "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_limit(api_client_cognito, stub_video_flow):
    """List segments with limit query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": 2, "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_object_id(
    api_client_cognito, media_objects, stub_video_flow
):
    """List segments with object_id query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={
            "object_id": media_objects[5]["object_id"],
            "timerange": "bad",
        },
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_page(api_client_cognito, stub_video_flow):
    """List segments with page query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"page": "200000000", "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_reverse_order(api_client_cognito, stub_video_flow):
    """List segments with reverse_order query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"reverse_order": "true", "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_400_timerange(api_client_cognito, stub_video_flow):
    """List segments with timerange query and bad limit specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"timerange": "[3:5_4:5)", "limit": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_List_Flow_Segments_HEAD_404(api_client_cognito):
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_limit(api_client_cognito):
    """List segments for invalid flow ID with limit query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": 2},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_accept_get_urls(api_client_cognito):
    """List segments for invalid flow ID with accept_get_urls query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"accept_get_urls": ""},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_object_id(api_client_cognito, media_objects):
    """List segments for invalid flow ID with object_id query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"object_id": media_objects[5]["object_id"]},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_page(api_client_cognito):
    """List segments for invalid flow ID with page query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"page": "200000000"},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_reverse_order(api_client_cognito):
    """List segments for invalid flow ID with reverse_order query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"reverse_order": "true"},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_List_Flow_Segments_HEAD_404_timerange(api_client_cognito):
    """List segments for invalid flow ID with timerange query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"timerange": "[3:5_4:5)"},
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


def test_Flow_Details_GET_200_include_timerange(api_client_cognito, stub_multi_flow):
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"include_timerange": "true"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "timerange" in response_json
    assert "segments_updated" in response_json


def test_Flow_Details_GET_200_timerange(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"include_timerange": "true", "timerange": "[1:0_3:0)"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "segments_updated" in response_json
    response_json = remove_dynamic_props(response_json)
    assert_equal_unordered(
        {
            **stub_video_flow,
            "label": "pytest",
            "description": "pytest",
            "timerange": "[1:0_3:0)",
            "avg_bit_rate": 6000000,
            "max_bit_rate": 6000000,
        },
        response_json,
    )


def test_List_Flows_GET_200_timerange_eternity(api_client_cognito):
    """List flows with eternity timerange query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "_"})
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 2 == len(response_json)


def test_List_Flows_GET_200_timerange_never(api_client_cognito):
    """List flows with never timerange query specified"""
    # Arrange
    path = "/flows"
    # Act
    response = api_client_cognito.request("GET", path, params={"timerange": "()"})
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 4 == len(response_json)


def test_List_Flow_Segments_GET_200(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    start_first = float(
        response_json[0]["timerange"].split("_")[0][1:].replace(":", ".")
    )
    start_last = float(
        response_json[-1]["timerange"].split("_")[0][1:].replace(":", ".")
    )
    assert 30 == len(response_json)
    assert start_first < start_last
    for record in response_json:
        assert "object_id" in record
        assert "timerange" in record
        assert "get_urls" in record
        assert 2 == len(record["get_urls"])


def test_List_Flow_Segments_GET_200_non_existant(api_client_cognito):
    """A request for segments from a non-existent flow will return an empty list, not a 404."""
    # Arrange
    path = f"/flows/{ID_404}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 0 == len(response_json)


def test_List_Flow_Segments_GET_200_accept_get_urls_empty(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"accept_get_urls": ""},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert "object_id" in record
        assert "timerange" in record
        assert "get_urls" not in record


def test_List_Flow_Segments_GET_200_accept_get_urls_single(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"accept_get_urls": create_storage_label()},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert "object_id" in record
        assert "timerange" in record
        assert "get_urls" in record
        # The direct and pre-signed URLs both carry the Storage Backend label
        assert 2 == len(record["get_urls"])
        assert {create_storage_label()} == {u["label"] for u in record["get_urls"]}
        assert [True] == [
            u["presigned"] for u in record["get_urls"] if "presigned" in u
        ]


def test_List_Flow_Segments_GET_200_accept_get_urls_single_presigned(
    api_client_cognito, stub_video_flow
):
    """The presigned parameter, not the label, selects the pre-signed URL"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"accept_get_urls": create_storage_label(), "presigned": "true"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert 1 == len(record["get_urls"])
        assert record["get_urls"][0]["presigned"] is True
        assert create_storage_label() == record["get_urls"][0]["label"]


def test_List_Flow_Segments_GET_200_accept_get_urls_multiple(
    api_client_cognito, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"accept_get_urls": f"{create_storage_label()},no_match"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert "object_id" in record
        assert "timerange" in record
        assert "get_urls" in record
        assert 2 == len(record["get_urls"])


# The deployed Storage Backend carries no tags (they are set out of band directly
# on the DynamoDB record), so storage_backend_tag[_exists] filters can only be
# proved by whether they include the untagged backend (tag_exists=false) or
# exclude it (a value filter, or tag_exists=true). These segments' get_urls are
# all controlled (from the default backend) with no stored uncontrolled ones, so
# excluding the backend empties get_urls, which is then dropped from the body.
def test_List_Flow_Segments_GET_200_storage_backend_tag_exists_false(
    api_client_cognito, stub_video_flow
):
    """tag_exists=false matches the untagged backend, so its get_urls remain."""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"storage_backend_tag_exists.nonexistent": "false"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert "get_urls" in record
        assert 2 == len(record["get_urls"])


def test_List_Flow_Segments_GET_200_storage_backend_tag_excludes_backend(
    api_client_cognito, stub_video_flow
):
    """A value filter matches no backend, so the backend's get_urls disappear."""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"storage_backend_tag.nonexistent": "value"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)
    for record in response_json:
        assert "get_urls" not in record


def test_List_Flow_Segments_GET_200_limit(api_client_cognito, stub_video_flow):
    """List segments with limit query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": 2},
    )
    # Assert
    assert_json_response(response, 200)
    assert_headers_present(
        response,
        "link",
        "x-paging-count",
        "x-paging-nextkey",
        "x-paging-reverse-order",
        "x-paging-timerange",
    )
    response_json = response.json()
    assert 2 == len(response_json)


def test_List_Flow_Segments_GET_200_object_id(
    api_client_cognito, media_objects, stub_video_flow
):
    """List segments with object_id query specified"""
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"object_id": object_id},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json)
    assert object_id == response_json[0]["object_id"]


def test_List_Flow_Segments_GET_200_object_id_page(
    api_client_cognito, media_objects, stub_video_flow
):
    """A page key combined with object_id is accepted as a valid start key for
    the object-id-index query"""
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"object_id": object_id, "limit": 1, "page": "0"},
    )
    # Assert
    assert_json_response(response, 200)
    assert isinstance(response.json(), list)


def test_List_Flow_Segments_GET_200_page(api_client_cognito, stub_video_flow):
    """List segments with page query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"page": "200000000"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 30 == len(response_json)


def test_List_Flow_Segments_GET_200_reverse_order(api_client_cognito, stub_video_flow):
    """List segments with reverse_order query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"reverse_order": "true"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    start_first = float(
        response_json[0]["timerange"].split("_")[0][1:].replace(":", ".")
    )
    start_last = float(
        response_json[-1]["timerange"].split("_")[0][1:].replace(":", ".")
    )
    assert 30 == len(response_json)
    assert start_first > start_last


def test_List_Flow_Segments_GET_200_timerange(api_client_cognito, stub_video_flow):
    """List segments with timerange query specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "[3:5_4:5)"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 2 == len(response_json)


def test_List_Flow_Segments_GET_200_follow_link_with_timerange(
    api_client_cognito, stub_video_flow
):
    """The Link header URL is usable as-is and keeps the timerange filter"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    first_page = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "[3:5_4:5)", "limit": 1},
    )
    assert_json_response(first_page, 200)
    next_url = first_page.links["next"]["url"]
    # Act
    response = requests.get(
        next_url, headers=api_client_cognito.default_headers, timeout=30
    )
    # Assert
    assert_json_response(response, 200)
    timeranges = [
        segment["timerange"] for segment in first_page.json() + response.json()
    ]
    assert ["[3:0_4:0)", "[4:0_5:0)"] == timeranges


def test_List_Flow_Segments_GET_200_include_object_timerange(
    api_client_cognito, stub_multi_flow
):
    """List segments with include_object_timerange query specified"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "[-60:0_-30:0)", "include_object_timerange": "true"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json)
    assert "object_timerange" in response_json[0]
    assert "[5:0_6:0)" == response_json[0]["object_timerange"]


def test_List_Flow_Segments_GET_400(api_client_cognito, stub_video_flow):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_400_limit(api_client_cognito, stub_video_flow):
    """List segments with limit query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": 2, "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_400_object_id(
    api_client_cognito, media_objects, stub_video_flow
):
    """List segments with object_id query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "object_id": media_objects[5]["object_id"],
            "timerange": "bad",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_400_page(api_client_cognito, stub_video_flow):
    """List segments with page query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"page": "200000000", "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_400_reverse_order(api_client_cognito, stub_video_flow):
    """List segments with reverse_order query and bad timerange specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"reverse_order": "true", "timerange": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_400_timerange(api_client_cognito, stub_video_flow):
    """List segments with timerange query and bad limit specified"""
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "[3:5_4:5)", "limit": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_List_Flow_Segments_GET_404(api_client_cognito):
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_List_Flow_Segments_GET_404_limit(api_client_cognito):
    """List segments for invalid flow ID with limit query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": 2},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_List_Flow_Segments_GET_404_object_id(api_client_cognito, media_objects):
    """List segments for invalid flow ID with object_id query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"object_id": media_objects[5]["object_id"]},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_List_Flow_Segments_GET_404_page(api_client_cognito):
    """List segments for invalid flow ID with page query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"page": "200000000"},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_List_Flow_Segments_GET_404_reverse_order(api_client_cognito):
    """List segments for invalid flow ID with reverse_order query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"reverse_order": "true"},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_List_Flow_Segments_GET_404_timerange(api_client_cognito):
    """List segments for invalid flow ID with timerange query specified"""
    # Arrange
    path = "/flows/invalid-id/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"timerange": "[3:5_4:5)"},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow ID in the path is invalid." == response_json["message"]


def test_Create_Flow_Segment_POST_400_request(api_client_cognito, stub_multi_flow):
    """Bad request body"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"bad": "body"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Create_Flow_Segment_POST_400_container(
    api_client_cognito, media_objects, stub_data_flow
):
    """Flow missing container"""
    # Arrange
    path = f"/flows/{stub_data_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[5]["object_id"],
            "timerange": "[0:0_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert "Bad request. The flow 'container' is not set." == response_json["message"]


def test_Create_Flow_Segment_POST_400_overlap(
    api_client_cognito, media_objects, stub_multi_flow
):
    """Timerange overlaps with existing segment"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[5]["object_id"],
            "timerange": "[0:100_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. The timerange of the segment MUST NOT overlap any other segment in the same Flow."
        == response_json["message"]
    )


@pytest.mark.parametrize("timerange", ["()", "(100:0)", "[100:0)"])
def test_Create_Flow_Segment_POST_400_empty_timerange(
    api_client_cognito, media_objects, stub_multi_flow, timerange
):
    """An empty timerange, including an exclusive single timestamp, is rejected"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"object_id": media_objects[5]["object_id"], "timerange": timerange},
    )
    # Assert
    assert_json_response(response, 400)
    assert (
        "Bad request. The timerange of the segment MUST NOT be empty."
        == response.json()["message"]
    )


@pytest.mark.parametrize("timerange", ["[100:0_", "_101:0)", "_"])
def test_Create_Flow_Segment_POST_400_unbounded_timerange(
    api_client_cognito, media_objects, stub_multi_flow, timerange
):
    """A Segment timerange must have both a finite start and finite end"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"object_id": media_objects[5]["object_id"], "timerange": timerange},
    )
    # Assert
    assert_json_response(response, 400)
    assert (
        "Bad request. The timerange of the segment MUST have a finite start and end."
        == response.json()["message"]
    )


def test_Create_Flow_Segment_POST_400_exclusive_timerange_start(
    api_client_cognito, media_objects, stub_multi_flow
):
    """A Segment timerange must have an inclusive start"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[5]["object_id"],
            "timerange": "(100:0_101:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    assert (
        "Bad request. The timerange start of the segment MUST be inclusive."
        == response.json()["message"]
    )


def test_Create_Flow_Segment_POST_400_incorrect_flow(
    api_client_cognito, media_objects, stub_multi_flow
):
    """Object allocated for a different flow cannot be used"""
    # Arrange
    path = f"/flows/{stub_multi_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": media_objects[-2]["object_id"],
            "timerange": "[0:100_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. The object id is not valid to be used for the flow id supplied."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_403(
    api_client_cognito, media_objects, stub_audio_flow
):
    # Arrange
    path = f"/flows/{stub_audio_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"object_id": media_objects[-1]["object_id"], "timerange": "[0:0_1:0)"},
    )
    # Assert
    assert_json_response(response, 403)
    response_json = response.json()
    assert (
        "Forbidden. You do not have permission to modify this flow. It may be marked read-only."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_404(api_client_cognito, media_objects):
    # Arrange
    path = f"/flows/{ID_404}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={"object_id": media_objects[-1]["object_id"], "timerange": "[0:0_1:0)"},
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The flow does not exist." == response_json["message"]


def test_Get_Media_Object_Information_HEAD_200(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Get_Media_Object_Information_HEAD_200_limit(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": "1"},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Get_Media_Object_Information_HEAD_200_page(
    api_client_cognito, media_objects, stub_video_flow
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    page = base64.b64encode(
        json.dumps(
            {
                "flow_id": stub_video_flow["id"],
                "timerange_end": 5999999999,
                "object_id": object_id,
            }
        ).encode("utf-8")
    ).decode("utf-8")
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": "1", "page": page},
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Get_Media_Object_Information_HEAD_400(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
        params={"limit": "bad"},
    )
    # Assert
    assert_json_response(response, 400, empty_body=True)


def test_Get_Media_Object_Information_HEAD_404(api_client_cognito):
    # Arrange
    object_id = "does-not-exist"
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 404, empty_body=True)


@pytest.mark.parametrize("method", ["GET", "HEAD"])
@pytest.mark.parametrize("page_key", ["object_id", "init_object_id"])
def test_Get_Media_Object_Information_404_page_nonexistent_object(
    api_client_cognito, stub_video_flow, method, page_key
):
    """A valid-looking page cursor cannot make a nonexistent Object appear"""
    # Arrange
    object_id = "paged-object-does-not-exist"
    page = base64.b64encode(
        json.dumps(
            {
                "flow_id": stub_video_flow["id"],
                "timerange_end": 0,
                page_key: object_id,
            }
        ).encode("utf-8")
    ).decode("utf-8")
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        method,
        path,
        params={"page": page},
    )
    # Assert
    assert_json_response(response, 404, empty_body=method == "HEAD")


def test_Get_Media_Object_Information_GET_200(
    api_client_cognito, media_objects, stub_video_flow
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert object_id == response_json["id"]
    assert 2 == len(response_json["referenced_by_flows"])
    assert stub_video_flow["id"] == response_json["first_referenced_by_flow"]
    assert "timerange" in response_json


def test_Get_Media_Object_Information_GET_200_limit(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": "1"},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json["referenced_by_flows"])


def test_Get_Media_Object_Information_GET_200_page(
    api_client_cognito, media_objects, stub_video_flow
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    page = base64.b64encode(
        json.dumps(
            {
                "flow_id": stub_video_flow["id"],
                "timerange_end": 5999999999,
                "object_id": object_id,
            }
        ).encode("utf-8")
    ).decode("utf-8")
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": "1", "page": page},
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json["referenced_by_flows"])


def test_Get_Media_Object_Information_GET_200_get_urls(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    label = create_storage_label()
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_get_urls": label,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    # The direct and pre-signed URLs both carry the Storage Backend label
    assert 2 == len(response_json["get_urls"])
    assert {label} == {get_url["label"] for get_url in response_json["get_urls"]}


def test_Get_Media_Object_Information_GET_200_get_urls_no_match(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_get_urls": "no_match",
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" not in response_json


def test_Get_Media_Object_Information_GET_200_with_storage_ids_default(
    api_client_cognito, media_objects, default_storage_id
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_storage_ids": default_storage_id,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])


def test_Get_Media_Object_Information_GET_200_with_storage_ids_multiple(
    api_client_cognito, media_objects, default_storage_id
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_storage_ids": ",".join([default_storage_id, ID_404]),
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])


def test_Get_Media_Object_Information_GET_200_with_storage_ids_missing(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_storage_ids": ID_404,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" not in response_json


def test_Get_Media_Object_Information_GET_400_with_storage_ids_bad(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "accept_storage_ids": "bad",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Get_Media_Object_Information_GET_200_tag_name(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "tag.test": "something else",
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json["referenced_by_flows"])


def test_Get_Media_Object_Information_GET_200_tag_exists_name(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "tag_exists.test": "true",
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 1 == len(response_json["referenced_by_flows"])


def test_Get_Media_Object_Information_GET_200_with_presigned_true(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "presigned": True,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 1 == len(response_json["get_urls"])
    assert "presigned" in response_json["get_urls"][0]
    assert response_json["get_urls"][0]["presigned"]


def test_Get_Media_Object_Information_GET_200_with_presigned_false(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "presigned": False,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 1 == len(response_json["get_urls"])


def test_Get_Media_Object_Information_GET_200_with_verbose_true(
    api_client_cognito, media_objects, default_storage_id
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "verbose_storage": True,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])
    assert "store_type" in response_json["get_urls"][0]
    assert "provider" in response_json["get_urls"][0]
    assert "region" in response_json["get_urls"][0]
    assert "store_product" in response_json["get_urls"][0]
    assert "storage_id" in response_json["get_urls"][0]
    assert "controlled" in response_json["get_urls"][0]
    assert "http_object_store" == response_json["get_urls"][0]["store_type"]
    assert "aws" == response_json["get_urls"][0]["provider"]
    assert REGION == response_json["get_urls"][0]["region"]
    assert "s3" == response_json["get_urls"][0]["store_product"]
    assert default_storage_id == response_json["get_urls"][0]["storage_id"]
    assert response_json["get_urls"][0]["controlled"]


def test_Get_Media_Object_Information_GET_200_with_verbose_false(
    api_client_cognito, media_objects
):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={
            "verbose_storage": False,
        },
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])
    assert "store_type" not in response_json["get_urls"][0]
    assert "provider" not in response_json["get_urls"][0]
    assert "region" not in response_json["get_urls"][0]
    assert "store_product" not in response_json["get_urls"][0]
    assert "storage_id" not in response_json["get_urls"][0]
    assert "controlled" not in response_json["get_urls"][0]


def test_Get_Media_Object_Information_GET_200_storage_backend_tag_excludes_backend(
    api_client_cognito, media_objects
):
    """A storage_backend_tag value filter matches no (untagged) backend, so the
    Media Object's controlled get_urls disappear. As on the segments endpoint,
    the deployed backend has no tags, so only exclusion is provable live."""
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET", path, params={"storage_backend_tag.nonexistent": "value"}
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert [] == response_json.get("get_urls", [])


def test_Get_Media_Object_Information_GET_400(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
        params={"limit": "bad"},
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert isinstance(response_json["message"], list)
    assert 0 < len(response_json["message"])


def test_Get_Media_Object_Information_GET_404(api_client_cognito):
    # Arrange
    object_id = "does-not-exist"
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 404)
    response_json = response.json()
    assert "The requested Object does not exist." == response_json["message"]


def test_Register_Media_Object_Instance_POST_201(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}/instances"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "label": "test-this",
            "url": "https://example.com/test",
        },
    )
    # Assert
    assert_json_response(response, 201)


def test_Register_Media_Object_Instance_POST_400(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}/instances"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={},
    )
    # Assert
    assert_json_response(response, 400)


def test_Register_Media_Object_Instance_POST_404(api_client_cognito):
    # Arrange
    path = f"/objects/{ID_404}/instances"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "label": "test-this",
            "url": "https://example.com/test",
        },
    )
    # Assert
    assert_json_response(response, 404)


def test_Delete_Media_Object_Instance_DELETE_204(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}/instances"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
        params={
            "label": "test-this",
        },
    )
    # Assert
    assert_json_response(response, 204, empty_body=True)


def test_Delete_Media_Object_Instance_DELETE_400(api_client_cognito, media_objects):
    # Arrange
    object_id = media_objects[5]["object_id"]
    path = f"/objects/{object_id}/instances"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
        params={},
    )
    # Assert
    assert_json_response(response, 400)


def test_Delete_Media_Object_Instance_DELETE_404(api_client_cognito):
    # Arrange
    path = f"/objects/{ID_404}/instances"
    # Act
    response = api_client_cognito.request(
        "DELETE",
        path,
        params={
            "label": "test-this",
        },
    )
    # Assert
    assert_json_response(response, 404)


def test_Create_Flow_Segment_POST_201_init_object_id(
    api_client_cognito,
    init_objects,
    init_media_objects,
    stub_init_flow,
    expect_webhooks,
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[0]["object_id"],
            "init_object_id": init_objects[0]["object_id"],
            "timerange": "[0:0_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_init_flow,
                },
            },
            ["event.flow.segments_updated"],
            # Segment-triggered flows/updated does not carry these metadata-edit
            # fields, so they must not be required present.
            ["event.flow.updated_by", "event.flow.metadata_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_init_flow["id"],
                    "segments": [
                        {
                            "object_id": init_media_objects[0]["object_id"],
                            "timerange": "[0:0_1:0)",
                            "get_urls": default_get_urls(),
                            "init_object": {
                                "object_id": init_objects[0]["object_id"],
                                "get_urls": default_get_urls(),
                            },
                        }
                    ],
                },
            },
            [
                "event.segments[].get_urls[].url",
                "event.segments[].init_object.get_urls[].url",
            ],
        ),
    )


def test_Create_Flow_Segment_POST_201_init_object_reuse(
    api_client_cognito,
    init_objects,
    init_media_objects,
    stub_init_flow,
    expect_webhooks,
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[1]["object_id"],
            "init_object_id": init_objects[0]["object_id"],
            "timerange": "[1:0_2:0)",
        },
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_init_flow,
                },
            },
            ["event.flow.segments_updated"],
            # Segment-triggered flows/updated does not carry these metadata-edit
            # fields, so they must not be required present.
            ["event.flow.updated_by", "event.flow.metadata_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_init_flow["id"],
                    "segments": [
                        {
                            "object_id": init_media_objects[1]["object_id"],
                            "timerange": "[1:0_2:0)",
                            "get_urls": default_get_urls(),
                            "init_object": {
                                "object_id": init_objects[0]["object_id"],
                                "get_urls": default_get_urls(),
                            },
                        }
                    ],
                },
            },
            [
                "event.segments[].get_urls[].url",
                "event.segments[].init_object.get_urls[].url",
            ],
        ),
    )


def test_Create_Flow_Segment_POST_201_object_reuse_with_init(
    api_client_cognito,
    init_objects,
    init_media_objects,
    stub_init_flow,
    expect_webhooks,
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[0]["object_id"],
            "timerange": "[2:0_3:0)",
        },
    )
    # Assert
    assert_json_response(response, 201)
    expect_webhooks(
        (
            {
                "event_type": "flows/updated",
                "event": {
                    "flow": stub_init_flow,
                },
            },
            ["event.flow.segments_updated"],
            # Segment-triggered flows/updated does not carry these metadata-edit
            # fields, so they must not be required present.
            ["event.flow.updated_by", "event.flow.metadata_updated"],
        ),
        (
            {
                "event_type": "flows/segments_added",
                "event": {
                    "flow_id": stub_init_flow["id"],
                    "segments": [
                        {
                            "object_id": init_media_objects[0]["object_id"],
                            "timerange": "[2:0_3:0)",
                            "get_urls": default_get_urls(),
                            "init_object": {
                                "object_id": init_objects[0]["object_id"],
                                "get_urls": default_get_urls(),
                            },
                        }
                    ],
                },
            },
            [
                "event.segments[].get_urls[].url",
                "event.segments[].init_object.get_urls[].url",
            ],
        ),
    )


def test_Create_Flow_Segment_POST_400_init_on_non_init_flow(
    api_client_cognito, init_media_objects, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[0]["object_id"],
            "timerange": "[999:0_1000:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. init_object_id may only be set when the Flow's `init_segments` is true."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_400_missing_init_on_init_flow(
    api_client_cognito, init_media_objects, stub_init_flow
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[2]["object_id"],
            "timerange": "[999:0_1000:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. This Flow uses initialisation segments so every Flow Segment MUST reference an init_object_id."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_400_init_object_as_media(
    api_client_cognito, init_objects, stub_video_flow
):
    # Arrange
    path = f"/flows/{stub_video_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_objects[0]["object_id"],
            "timerange": "[999:0_1000:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. An initialisation segment Object cannot be used as a media segment Object."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_400_media_object_as_init(
    api_client_cognito, init_media_objects, stub_init_flow
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[2]["object_id"],
            "init_object_id": init_media_objects[0]["object_id"],
            "timerange": "[0:0_1:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. A media segment Object cannot be used as an initialisation segment Object."
        == response_json["message"]
    )


def test_Create_Flow_Segment_POST_400_changed_init_object_id(
    api_client_cognito, init_objects, init_media_objects, stub_init_flow
):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "POST",
        path,
        json={
            "object_id": init_media_objects[0]["object_id"],
            "init_object_id": init_objects[1]["object_id"],
            "timerange": "[999:0_1000:0)",
        },
    )
    # Assert
    assert_json_response(response, 400)
    response_json = response.json()
    assert (
        "Bad request. The init_object_id must not change when Media Objects are re-used."
        == response_json["message"]
    )


def test_List_Flow_Segments_GET_200_init_object(api_client_cognito, stub_init_flow):
    # Arrange
    path = f"/flows/{stub_init_flow['id']}/segments"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert 3 == len(response_json)
    for record in response_json:
        assert "object_id" in record
        assert "timerange" in record
        assert "get_urls" in record
        assert 2 == len(record["get_urls"])
        assert "init_object" in record
        assert "object_id" in record["init_object"]
        assert "get_urls" in record["init_object"]
        assert 2 == len(record["init_object"]["get_urls"])


def test_Get_Media_Object_Information_HEAD_200_init_object(
    api_client_cognito, init_objects
):
    # Arrange
    object_id = init_objects[0]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "HEAD",
        path,
    )
    # Assert
    assert_json_response(response, 200, empty_body=True)


def test_Get_Media_Object_Information_GET_200_init_object(
    api_client_cognito, init_objects, stub_init_flow
):
    # Arrange
    object_id = init_objects[0]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert object_id == response_json["id"]
    assert [stub_init_flow["id"]] == response_json["referenced_by_flows"]
    assert stub_init_flow["id"] == response_json["first_referenced_by_flow"]
    assert "timerange" not in response_json
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])
    assert "init_object" not in response_json


def test_Get_Media_Object_Information_GET_200_media_object_shows_init(
    api_client_cognito, init_objects, init_media_objects, stub_init_flow
):
    # Arrange
    object_id = init_media_objects[0]["object_id"]
    path = f"/objects/{object_id}"
    # Act
    response = api_client_cognito.request(
        "GET",
        path,
    )
    # Assert
    assert_json_response(response, 200)
    response_json = response.json()
    assert object_id == response_json["id"]
    assert [stub_init_flow["id"]] == response_json["referenced_by_flows"]
    assert stub_init_flow["id"] == response_json["first_referenced_by_flow"]
    assert "timerange" in response_json
    assert "get_urls" in response_json
    assert 2 == len(response_json["get_urls"])
    assert "init_object" in response_json
    assert "id" in response_json["init_object"]
    assert init_objects[0]["object_id"] == response_json["init_object"]["id"]
    assert "get_urls" in response_json["init_object"]
    assert 2 == len(response_json["init_object"]["get_urls"])
