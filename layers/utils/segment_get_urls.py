import concurrent.futures
from typing import Optional
from urllib.parse import urlparse

from aws_lambda_powertools import Tracer
from dynamodb import list_storage_backends
from schema import Storagebackend
from utils import direct_s3_url, generate_presigned_url, model_dump, tags_match

tracer = Tracer()


@tracer.capture_method(capture_response=False)
def create_presigned_get_url(s3_url: str) -> tuple[str, str]:
    """Generate a presigned URL for S3 object access.

    Args:
        s3_url: The original S3 URL

    Returns:
        Tuple of (original_url, presigned_url)
    """
    url_parse = urlparse(s3_url)
    url = generate_presigned_url(
        "get_object",
        url_parse.netloc.split(".")[0],
        url_parse.path.split("/", 1)[1],
    )
    return (s3_url, url)


@tracer.capture_method(capture_response=False)
def create_direct_s3_get_url(
    object_id: str, storage_backend: dict[str, str], include_storage_id: bool
) -> dict[str, str]:
    """Generate a non-signed S3 URL for object access.

    Args:
        object_id: The S3 object identifier
        storage_backend: Storage backend configuration dict

    Returns:
        Dict containing label and URL
    """
    get_url = {
        "label": storage_backend["label"],
        "url": direct_s3_url(
            storage_backend["bucket_name"], storage_backend["region"], object_id
        ),
    }
    if include_storage_id:
        get_url["storage_id"] = storage_backend["id"]
    return get_url


@tracer.capture_method(capture_response=False)
def create_presigned_urls_parallel(url_set: set[str]) -> dict[str, str]:
    """Generate presigned URLs in parallel using ThreadPoolExecutor.

    Args:
        url_set: Set of s3 URLs to generate presigned URLs for

    Returns:
        Dict mapping original URLs to presigned URLs
    """
    # Asynchronous call to pre-signed url API
    with concurrent.futures.ThreadPoolExecutor() as executor:
        futures = []
        for s3_url in url_set:
            futures.append(executor.submit(create_presigned_get_url, s3_url))
    # Build dict of returned urls
    url_mapping = {}
    for future in futures:
        key, url = future.result()
        url_mapping[key] = url
    return url_mapping


@tracer.capture_method(capture_response=False)
def get_storage_backends(
    accept_storage_ids: Optional[str],
    tag_values: Optional[dict] = None,
    tag_exists: Optional[dict] = None,
) -> dict[str, dict]:
    """Get storage backend configurations for accepted storage ids.

    Args:
        accept_storage_ids: Comma-separated storage IDs to filter by
        tag_values: storage_backend_tag.{name} filters (value in comma list)
        tag_exists: storage_backend_tag_exists.{name} filters (presence)

    Returns:
        Dict mapping storage IDs to their backend configurations
    """
    storage_backends = {
        storage_backend["id"]: storage_backend
        for storage_backend in list_storage_backends()
    }
    if tag_values or tag_exists:
        storage_backends = {
            k: v
            for k, v in storage_backends.items()
            if tags_match(v.get("tags"), tag_values or {}, tag_exists or {})
        }
    if not accept_storage_ids:
        return storage_backends
    filter_ids = set(accept_storage_ids.split(",")) if accept_storage_ids else None
    return {k: v for k, v in storage_backends.items() if k in filter_ids}


def mark_uncontrolled(get_urls: list[dict]) -> list[dict]:
    """Returns copies of caller-supplied get_urls marked as uncontrolled.

    The spec says to assume `controlled` is true when it is unset, so URLs that
    this service does not manage must say so explicitly.
    """
    return [{**get_url, "controlled": False} for get_url in get_urls]


def verbose_storage_fields(storage_backend: dict) -> dict:
    """Returns the Storage Backend fields added to a verbose get_url, reduced to
    the Storage Backend schema so internal record fields (e.g. bucket_name) are
    not exposed."""
    return model_dump(Storagebackend(**storage_backend))


@tracer.capture_method(capture_response=False)
def create_segment_access_urls(
    segment: dict,
    storage_backend: dict,
    generate_presigned_urls: bool,
    verbose_storage: bool,
    include_storage_id: bool,
) -> list[dict]:
    """Generate controlled access URLs for a segment.

    Args:
        segment: Segment dictionary containing object_id
        storage_backend: Storage backend configuration
        generate_presigned_urls: Whether to generate presigned URLs
        verbose_storage: Whether to include verbose storage info

    Returns:
        list of URL dictionaries with labels and URLs
    """
    direct_url = create_direct_s3_get_url(
        segment["object_id"], storage_backend, include_storage_id
    )
    if verbose_storage:
        direct_url = {
            **direct_url,
            **verbose_storage_fields(storage_backend),
            "storage_id": storage_backend["id"],
            "controlled": True,
        }
    get_urls = [direct_url]
    if generate_presigned_urls:
        # A controlled URL carries its Storage Backend's label; the presigned
        # flag alone distinguishes the pre-signed instance
        get_urls.append({**direct_url, "presigned": True})
    return get_urls


@tracer.capture_method(capture_response=False)
def populate_get_urls(
    segments: list[dict],
    accept_get_urls: Optional[str] = None,
    verbose_storage: Optional[bool] = None,
    accept_storage_ids: Optional[str] = None,
    presigned: Optional[bool] = None,
    include_storage_id: Optional[bool] = False,
    storage_backend_tag_values: Optional[dict] = None,
    storage_backend_tag_exists: Optional[dict] = None,
) -> None:
    """Populate the object get_urls based on the supplied parameters.

    Args:
        segments: list of segment dictionaries to populate URLs for
        accept_get_urls: Comma-separated list of URL labels to accept
        verbose_storage: Whether to include verbose storage information
        accept_storage_ids: Comma-separated storage IDs to filter by
        presigned: Whether to generate presigned URLs only
        storage_backend_tag_values: storage_backend_tag.{name} filters
        storage_backend_tag_exists: storage_backend_tag_exists.{name} filters
    """
    # Early return if no urls are requested
    if accept_get_urls == "":
        for segment in segments:
            segment["get_urls"] = []
            if segment.get("init_object_id"):
                init_id = segment.pop("init_object_id")
                segment.pop("init_storage_ids", None)
                segment.pop("init_get_urls", None)
                segment["init_object"] = {"object_id": init_id, "get_urls": []}
        return
    should_create_presigned_urls = presigned or presigned is None
    filter_labels = (
        None if accept_get_urls is None else accept_get_urls.split(",")
    )  # Test explicitly for None as empty string has special meaning but would be falsey
    storage_backends = get_storage_backends(
        accept_storage_ids,
        storage_backend_tag_values,
        storage_backend_tag_exists,
    )
    default_storage_backend = next(
        (v for v in storage_backends.values() if v.get("default_storage")), None
    )
    # Keep track of unique needed presigned urls during the loop
    urls_needing_presigning = set()
    for segment in segments:
        storage_ids = segment.get("storage_ids", [])
        get_urls = (
            [] if accept_storage_ids else mark_uncontrolled(segment.get("get_urls", []))
        )
        if not storage_ids and not segment.get("get_urls"):
            if default_storage_backend:
                get_urls.extend(
                    create_segment_access_urls(
                        segment,
                        default_storage_backend,
                        should_create_presigned_urls,
                        verbose_storage,
                        include_storage_id,
                    )
                )
        for storage_id in storage_ids:
            if storage_backends.get(storage_id):
                get_urls.extend(
                    create_segment_access_urls(
                        segment,
                        storage_backends[storage_id],
                        should_create_presigned_urls,
                        verbose_storage,
                        include_storage_id,
                    )
                )
        if filter_labels:
            get_urls = [
                get_url for get_url in get_urls if get_url["label"] in filter_labels
            ]
        if presigned is not None:
            get_urls = [
                get_url
                for get_url in get_urls
                if get_url.get("presigned", False) == presigned
            ]
        # Add needed presigned urls to set for later parallel processing
        urls_needing_presigning.update(
            get_url["url"] for get_url in get_urls if get_url.get("presigned", False)
        )
        segment["get_urls"] = get_urls
    # Generate presigned urls for all unique urls needed
    presigned_url_mapping = create_presigned_urls_parallel(urls_needing_presigning)
    # Update the url for the presigned get_urls present
    for segment in segments:
        get_urls = []
        for get_url in segment["get_urls"]:
            if get_url.get("presigned", False):
                get_urls.append(
                    {**get_url, "url": presigned_url_mapping[get_url["url"]]}
                )
            else:
                get_urls.append(get_url)
        segment["get_urls"] = get_urls
    # Build init_object for segments that have init_object_id
    init_segments = [s for s in segments if s.get("init_object_id")]
    if not init_segments:
        return
    # Deduplicate init objects by id
    init_object_map = {}
    for segment in init_segments:
        init_id = segment["init_object_id"]
        if init_id not in init_object_map:
            init_object_map[init_id] = {
                "object_id": init_id,
                "storage_ids": list(segment.get("init_storage_ids", [])),
                "uncontrolled_get_urls": list(segment.get("init_get_urls", [])),
            }
        else:
            for sid in segment.get("init_storage_ids", []):
                if sid not in init_object_map[init_id]["storage_ids"]:
                    init_object_map[init_id]["storage_ids"].append(sid)
            for get_url in segment.get("init_get_urls", []):
                if get_url not in init_object_map[init_id]["uncontrolled_get_urls"]:
                    init_object_map[init_id]["uncontrolled_get_urls"].append(get_url)
    # Generate get_urls for each unique init object
    for item in init_object_map.values():
        storage_ids = item.get("storage_ids", [])
        get_urls = (
            []
            if accept_storage_ids
            else mark_uncontrolled(item.get("uncontrolled_get_urls", []))
        )
        if not storage_ids and not item.get("uncontrolled_get_urls"):
            if default_storage_backend:
                get_urls.extend(
                    create_segment_access_urls(
                        item,
                        default_storage_backend,
                        should_create_presigned_urls,
                        verbose_storage,
                        include_storage_id,
                    )
                )
        for storage_id in storage_ids:
            if storage_backends.get(storage_id):
                get_urls.extend(
                    create_segment_access_urls(
                        item,
                        storage_backends[storage_id],
                        should_create_presigned_urls,
                        verbose_storage,
                        include_storage_id,
                    )
                )
        if filter_labels:
            get_urls = [
                get_url for get_url in get_urls if get_url["label"] in filter_labels
            ]
        if presigned is not None:
            get_urls = [
                get_url
                for get_url in get_urls
                if get_url.get("presigned", False) == presigned
            ]
        item["get_urls"] = get_urls
    # Generate presigned urls for init objects
    init_urls_needing_presigning = {
        get_url["url"]
        for item in init_object_map.values()
        for get_url in item["get_urls"]
        if get_url.get("presigned", False)
    }
    if init_urls_needing_presigning:
        init_presigned_mapping = create_presigned_urls_parallel(
            init_urls_needing_presigning
        )
        for item in init_object_map.values():
            item["get_urls"] = [
                (
                    {**get_url, "url": init_presigned_mapping[get_url["url"]]}
                    if get_url.get("presigned", False)
                    else get_url
                )
                for get_url in item["get_urls"]
            ]
    # Attach init_object to segments and remove init_object_id
    for segment in init_segments:
        init_id = segment.pop("init_object_id")
        segment.pop("init_storage_ids", None)
        segment.pop("init_get_urls", None)
        segment["init_object"] = {
            "object_id": init_id,
            "get_urls": init_object_map[init_id]["get_urls"],
        }
