DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
DEFAULT_PAGE_LIMIT = 30
MAX_PAGE_LIMIT = 300
# A Lambda response can be at most 6 MB. A list page whose items would exceed
# this budget ends early with a continuation key; the remaining ~1 MB covers
# the response headers and the rest of the Lambda proxy response.
MAX_RESPONSE_ITEMS_BYTES = 5_000_000
# Upper bound on the number of raw Neptune pages GET /flows will scan while the
# timerange post-filter is discarding every result. Prevents a store full of
# non-matching Flows from stalling the request past the API Gateway 29s limit.
MAX_TIMERANGE_FILTER_PAGES = 10
DELETE_BATCH_SIZE = 100
MAX_MESSAGE_SIZE = 250000
LAMBDA_TIME_REMAINING = 5000
DEFAULT_PUT_LIMIT = 100
FLOW_PUT_IGNORE_FIELDS = [
    "created",
    "metadata_updated",
    "segments_updated",
    "collected_by",
    "timerange",
]
SERIALISE_PREFIX = "SERIALISE_"
RETURN_LITERAL = {
    "source": "source {.*, tags: t {.*}, source_collection: collect(DISTINCT c {.*, id: sc.id}), collected_by: collect(DISTINCT cb.id)}",
    "flow": "flow {.*, source_id: s.id, essence_parameters: e {.*}, tags: t {.*}, flow_collection: collect(DISTINCT c {.*, id: fc.id}), collected_by: collect(DISTINCT cb.id)}",
    "delete_request": "delete_request {.*, error: CASE WHEN e.type IS NULL THEN NULL ELSE e {.*} END}",
    "webhook": "webhook {.*, tags: t {.*}}",
    "profile": "profile {.*, tags: t {.*}, flow_metadata: fm {.*, essence_parameters: e {.*}}}",
}
MIN_OBJECT_TIMEOUT_SECS = 3600
MIN_PRESIGNED_URL_TIMEOUT_SECS = 3600
SERVICE_INFO_ID = "1"
DDB_MAX_RETRIES = 3
# Internal fields, never returned by the API. A segment row records when it was
# written and a delete request when it was accepted (both epoch nanoseconds),
# so a delete request only removes segments that existed when it was accepted.
SEGMENT_WRITTEN_AT = "written_at"
DELETE_REQUEST_ACCEPTED_AT = "accepted_at"
# Internal field on a storage row, never returned by the API. Object cleanup
# sets it (epoch nanoseconds) when it finds no segment using the Object, and
# segment registration will not reuse the Object while it is set. Cleanup then
# re-checks after OBJECT_CLEANUP_RECHECK_DELAY_SECS, once the object-id indexes
# have caught up, and deletes the media only if still nothing uses it.
OBJECT_DELETING = "deleting"
OBJECT_CLEANUP_RECHECK_DELAY_SECS = 60
# MUST match maxReceiveCount on DeleteRequestQueue's RedrivePolicy in template.yaml.
# On the final receive the worker records the error on the delete request.
DELETE_REQUEST_MAX_RECEIVE_COUNT = 3
ADMIN_SCOPE = "tams-api/admin"
# Uncompressed codecs that require bit_depth and unc_parameters.unc_type
RAW_CODECS = {"audio/x-raw-int", "audio/x-raw-float", "video/raw"}
# Packed YUV unc_types that require horiz_chroma_subs and vert_chroma_subs.
# "planar" is excluded as it may hold either YUV or RGB components.
YUV_UNC_TYPES = {"YUYV", "UYVY", "AYUV", "v210", "v216"}
