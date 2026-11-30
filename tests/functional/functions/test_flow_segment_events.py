"""Events published, and Neptune queries made, when Flow Segments are registered.

These tests pin down today's behaviour of POST /flows/{flowId}/segments and of
update_flow_segments_updated, which the segment-delete path also calls. Changes
to how event resources are resolved must keep every assertion here passing,
apart from the Neptune query counts. Those are pinned so that any change in the
number of queries shows up in the test diff.

Events are captured at the EventBridge client, so the tests do not depend on
which module publishes them. Neptune is answered by FakeNeptune, a small model
of one Flow and its Source that can also simulate another client changing the
Flow's collection part-way through a request.
"""

import json
import uuid
from http import HTTPStatus
from unittest.mock import MagicMock

import pytest

pytestmark = [
    pytest.mark.functional,
]

SOURCE_ID = str(uuid.uuid4())
PARENT_FLOW_IDS = [str(uuid.uuid4()), str(uuid.uuid4())]
PARENT_SOURCE_IDS = [str(uuid.uuid4())]
NEW_PARENT_FLOW_ID = str(uuid.uuid4())

# (Flow's collected_by, Source's collected_by)
COLLECTION_CASES = [
    pytest.param([], [], id="uncollected"),
    pytest.param(PARENT_FLOW_IDS, [], id="flow-collected"),
    pytest.param([], PARENT_SOURCE_IDS, id="source-collected"),
    pytest.param(PARENT_FLOW_IDS, PARENT_SOURCE_IDS, id="both-collected"),
]


class FakeNeptune:
    """Answers the openCypher queries made while registering Flow Segments.

    Holds one Flow, its Source ID and both collected_by lists. Every query is
    recorded by kind in `calls`. A callable stored in `after[kind]` runs once,
    straight after the next query of that kind is answered, to simulate another
    client changing the graph at that point.
    """

    def __init__(self, flow_id, flow_collected_by, source_collected_by):
        self.flow_id = flow_id
        self.flow_collected_by = list(flow_collected_by)
        self.source_collected_by = list(source_collected_by)
        self.flow_exists = True
        self.calls = []
        self.after = {}

    def flow_record(self):
        return {
            "flow": {
                "id": self.flow_id,
                "source_id": SOURCE_ID,
                "format": "urn:x-nmos:format:video",
                "codec": "video/h264",
                "container": "video/mp2t",
                "essence_parameters": {"frame_width": 1920, "frame_height": 1080},
                "tags": {},
                "flow_collection": [],
                "collected_by": list(self.flow_collected_by),
            }
        }

    @staticmethod
    def classify(query):
        if "source_collected_by" in query:
            return "source_collected_by"
        if "flow_collected_by" in query:
            return "flow_collected_by"
        if "segments_updated" in query:
            return "set_segments_updated"
        if "RETURN flow {" in query:
            return "read_flow"
        raise AssertionError(f"Unexpected Neptune query: {query}")

    def __call__(self, openCypherQuery):  # pylint: disable=invalid-name
        kind = self.classify(openCypherQuery)
        self.calls.append(kind)
        if kind == "source_collected_by":
            response = {
                "results": [{"source_collected_by": list(self.source_collected_by)}]
            }
        elif kind == "flow_collected_by":
            response = {
                "results": [{"flow_collected_by": list(self.flow_collected_by)}]
            }
        else:
            response = {"results": [self.flow_record()] if self.flow_exists else []}
        hook = self.after.pop(kind, None)
        if hook:
            hook()
        return response


############
# FIXTURES #
############


@pytest.fixture(scope="module")
def api_flow_segments():
    """Import the Flow Segments Lambda handler after moto is active."""
    # pylint: disable=import-outside-toplevel
    from api_flow_segments import app

    return app


@pytest.fixture(scope="module")
def neptune_module():
    """Import the neptune layer module after moto is active."""
    # pylint: disable=import-outside-toplevel
    import neptune

    return neptune


@pytest.fixture
def published_events(monkeypatch):
    """Capture every event sent to EventBridge, whichever module publishes it.

    Resources are copied when the event is published, so a list changed
    afterwards cannot alter what was recorded.
    """
    # pylint: disable=import-outside-toplevel
    import utils

    monkeypatch.setenv("EVENT_BUS", "test-event-bus")
    events = []

    def put_events(Entries):  # pylint: disable=invalid-name
        for entry in Entries:
            events.append(
                {
                    "detail_type": entry["DetailType"],
                    "detail": json.loads(entry["Detail"]),
                    "resources": list(entry["Resources"]),
                }
            )

    client = MagicMock()
    client.put_events.side_effect = put_events
    monkeypatch.setattr(utils, "events", client)
    return events


@pytest.fixture
def fake_neptune(mock_neptune_client):
    """Install a FakeNeptune for a new Flow as the Neptune client's responder."""

    def _install(flow_collected_by, source_collected_by):
        fake = FakeNeptune(str(uuid.uuid4()), flow_collected_by, source_collected_by)
        mock_neptune_client.execute_open_cypher_query.side_effect = fake
        return fake

    return _install


#############
# FUNCTIONS #
#############


def new_segment(start_seconds):
    """A two-second Segment backed by a new uncontrolled Object."""
    object_id = str(uuid.uuid4())
    return {
        "object_id": object_id,
        "timerange": f"[{start_seconds}:0_{start_seconds + 2}:0)",
        "get_urls": [{"url": f"https://example.com/{object_id}", "label": "external"}],
    }


def post_segments(api_flow_segments, api_event_factory, lambda_context, flow_id, body):
    event = api_event_factory("POST", f"/flows/{flow_id}/segments", json_body=body)
    event["requestContext"]["authorizer"] = {"username": "pytest"}
    return api_flow_segments.lambda_handler(event, lambda_context)


def expected_resources(flow_id, flow_collected_by, source_collected_by):
    return {
        f"tams:flow:{flow_id}",
        f"tams:source:{SOURCE_ID}",
        *(f"tams:flow-collected-by:{c_id}" for c_id in flow_collected_by),
        *(f"tams:source-collected-by:{s_id}" for s_id in source_collected_by),
    }


def assert_no_duplicate_resources(event):
    assert len(event["resources"]) == len(set(event["resources"])), (
        f"{event['detail_type']} has duplicate resources: {event['resources']}"
    )


def assert_body_matches_routing(flows_updated_event):
    """Webhooks are routed by an event's resources, so the Flow-collected-by
    resources of a flows/updated event must match the collected_by in its body.
    """
    routed = {
        r[len("tams:flow-collected-by:") :]
        for r in flows_updated_event["resources"]
        if r.startswith("tams:flow-collected-by:")
    }
    assert routed == set(flows_updated_event["detail"]["flow"]["collected_by"])


#########
# TESTS #
#########


# pylint: disable=redefined-outer-name
@pytest.mark.parametrize("segment_count", [1, 2], ids=["single", "bulk"])
@pytest.mark.parametrize(("flow_collected_by", "source_collected_by"), COLLECTION_CASES)
def test_segment_registration_events(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    fake_neptune,
    published_events,
    flow_collected_by,
    source_collected_by,
    segment_count,
):
    """Each registered Segment publishes flows/updated then flows/segments_added.
    Both carry the Flow, its Source and every Flow and Source that collects them,
    with no duplicates, and flows/segments_added carries exactly one Segment.
    """
    # Arrange
    fake = fake_neptune(flow_collected_by, source_collected_by)
    segments = [new_segment(2 * n) for n in range(segment_count)]
    body = segments[0] if segment_count == 1 else segments

    # Act
    response = post_segments(
        api_flow_segments, api_event_factory, lambda_context, fake.flow_id, body
    )

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert [event["detail_type"] for event in published_events] == [
        "flows/updated",
        "flows/segments_added",
    ] * segment_count
    resources = expected_resources(fake.flow_id, flow_collected_by, source_collected_by)
    for event in published_events:
        assert set(event["resources"]) == resources
        assert_no_duplicate_resources(event)
    for event in published_events[0::2]:
        assert event["detail"]["flow"]["id"] == fake.flow_id
        assert_body_matches_routing(event)
    for event, segment in zip(published_events[1::2], segments):
        assert event["detail"]["flow_id"] == fake.flow_id
        assert [s["object_id"] for s in event["detail"]["segments"]] == [
            segment["object_id"]
        ]


@pytest.mark.parametrize(
    ("segment_count", "flow_collected_by", "expected_queries"),
    [
        # Read the Flow, then per Segment: write segments_updated, and look up
        # Source collected-by for each event, plus Flow collected-by for each
        # event when the Flow is in no collection.
        pytest.param(1, [], 6, id="single-flow-uncollected"),
        pytest.param(1, PARENT_FLOW_IDS, 4, id="single-flow-collected"),
        pytest.param(2, [], 11, id="bulk-flow-uncollected"),
        pytest.param(2, PARENT_FLOW_IDS, 7, id="bulk-flow-collected"),
    ],
)
def test_segment_registration_neptune_query_count(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    fake_neptune,
    published_events,  # pylint: disable=unused-argument
    segment_count,
    flow_collected_by,
    expected_queries,
):
    """Number of Neptune queries for one Segment POST request."""
    # Arrange
    fake = fake_neptune(flow_collected_by, [])
    segments = [new_segment(2 * n) for n in range(segment_count)]
    body = segments[0] if segment_count == 1 else segments

    # Act
    post_segments(
        api_flow_segments, api_event_factory, lambda_context, fake.flow_id, body
    )

    # Assert
    assert len(fake.calls) == expected_queries, fake.calls


def test_flow_deleted_during_registration_still_publishes_segments_added(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    fake_neptune,
    published_events,
):
    """If the Flow is deleted after it is read, writing segments_updated finds
    nothing. No flows/updated is published, but the Segment is still registered
    and flows/segments_added is still published.
    """
    # Arrange
    fake = fake_neptune([], [])

    def delete_flow():
        fake.flow_exists = False

    fake.after["read_flow"] = delete_flow

    # Act
    response = post_segments(
        api_flow_segments,
        api_event_factory,
        lambda_context,
        fake.flow_id,
        new_segment(0),
    )

    # Assert
    assert response["statusCode"] == HTTPStatus.CREATED.value
    assert [event["detail_type"] for event in published_events] == [
        "flows/segments_added"
    ]
    assert set(published_events[0]["resources"]) == expected_resources(
        fake.flow_id, [], []
    )


def test_collection_change_before_segments_updated_write(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    fake_neptune,
    published_events,
):
    """Another client adds the Flow to a collection after this request reads the
    Flow but before it writes segments_updated.

    Either order of the two requests is a valid outcome. What must hold is that
    flows/updated routes by the collected_by in its own body, and that both
    events for the Segment route the same way.
    """
    # Arrange
    fake = fake_neptune([], [])
    fake.after["read_flow"] = lambda: fake.flow_collected_by.append(NEW_PARENT_FLOW_ID)

    # Act
    post_segments(
        api_flow_segments,
        api_event_factory,
        lambda_context,
        fake.flow_id,
        new_segment(0),
    )

    # Assert
    flows_updated, segments_added = published_events
    assert_body_matches_routing(flows_updated)
    assert set(flows_updated["resources"]) == set(segments_added["resources"])


@pytest.mark.xfail(
    strict=True,
    reason=(
        "Known issue (#166): for a Flow in no collection, collected_by is read "
        "again after the segments_updated write, so flows/updated can route by "
        "newer state than its body shows. Taking the resources from the write's "
        "own result fixes this; remove this marker when it does."
    ),
)
def test_collection_change_after_segments_updated_write(
    lambda_context,
    api_event_factory,
    api_flow_segments,
    fake_neptune,
    published_events,
):
    """Another client adds the Flow to a collection straight after this request
    writes segments_updated. The same rules apply as in
    test_collection_change_before_segments_updated_write.
    """
    # Arrange
    fake = fake_neptune([], [])
    fake.after["set_segments_updated"] = lambda: fake.flow_collected_by.append(
        NEW_PARENT_FLOW_ID
    )

    # Act
    post_segments(
        api_flow_segments,
        api_event_factory,
        lambda_context,
        fake.flow_id,
        new_segment(0),
    )

    # Assert
    flows_updated, segments_added = published_events
    assert_body_matches_routing(flows_updated)
    assert set(flows_updated["resources"]) == set(segments_added["resources"])


@pytest.mark.parametrize(("flow_collected_by", "source_collected_by"), COLLECTION_CASES)
def test_update_flow_segments_updated_publishes_flows_updated(
    neptune_module,
    fake_neptune,
    published_events,
    flow_collected_by,
    source_collected_by,
):
    """update_flow_segments_updated is also called by the segment-delete path
    after each batch of deletes, with only a Flow ID. Its event must not change.
    """
    # Arrange
    fake = fake_neptune(flow_collected_by, source_collected_by)

    # Act
    neptune_module.update_flow_segments_updated(fake.flow_id)

    # Assert
    assert [event["detail_type"] for event in published_events] == ["flows/updated"]
    event = published_events[0]
    assert set(event["resources"]) == expected_resources(
        fake.flow_id, flow_collected_by, source_collected_by
    )
    assert_no_duplicate_resources(event)
    assert event["detail"]["flow"]["id"] == fake.flow_id
    assert_body_matches_routing(event)


def test_update_flow_segments_updated_ignores_missing_flow(
    neptune_module, fake_neptune, published_events
):
    """On the delete path the Flow may already be deleted. Nothing is published
    and no error is raised.
    """
    # Arrange
    fake = fake_neptune([], [])
    fake.flow_exists = False

    # Act
    neptune_module.update_flow_segments_updated(fake.flow_id)

    # Assert
    assert not published_events


@pytest.mark.parametrize(
    ("flow_collected_by", "expected_queries"),
    [
        # Write segments_updated, look up Source collected-by, and look up Flow
        # collected-by when the Flow is in no collection.
        pytest.param([], 3, id="flow-uncollected"),
        pytest.param(PARENT_FLOW_IDS, 2, id="flow-collected"),
    ],
)
def test_update_flow_segments_updated_neptune_query_count(
    neptune_module,
    fake_neptune,
    published_events,  # pylint: disable=unused-argument
    flow_collected_by,
    expected_queries,
):
    """Number of Neptune queries for one call, as made by the delete path."""
    # Arrange
    fake = fake_neptune(flow_collected_by, [])

    # Act
    neptune_module.update_flow_segments_updated(fake.flow_id)

    # Assert
    assert len(fake.calls) == expected_queries, fake.calls
