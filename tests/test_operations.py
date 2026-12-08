"""Every operation of the spec, called through the SDK with everything it takes."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from itertools import islice
from typing import Any

import httpx
import pytest
from conftest import Connect
from generate import REF_PREFIX, stale
from mock_api import OPERATIONS, SCHEMAS, SPEC, MockApi, event, example, frame, ok, sse

from sparklecomputer.types import SparkleModel, UnknownEvent

PAGE = {"limit": 7, "cursor": "c1"}
SINCE = datetime(2026, 12, 1, tzinfo=timezone.utc)

# The call of each operation, given a client and the operation's request body.
CALLS: dict[str, Callable[[Any, dict[str, Any]], Any]] = {
    "addConversationTurns": lambda s, body: s.conversations.turns.send("cnv_1", body["turns"]),
    "createAudioSession": lambda s, body: s.conversations.audio.create_session("cnv_1", **body),
    "createConnection": lambda s, body: s.connections.create(**body),
    "createConversation": lambda s, body: s.conversations.create(**body),
    "createCustomMoment": lambda s, body: s.moments.create(**body),
    "createDestination": lambda s, body: s.destinations.create(**body),
    "createWebhookSubscription": lambda s, body: s.webhooks.create(**body),
    "deleteConnection": lambda s, _: s.connections.delete("con_1"),
    "deleteConversation": lambda s, _: s.conversations.delete("cnv_1"),
    "deleteCustomMoment": lambda s, _: s.moments.delete("mdef_1"),
    "deleteDestination": lambda s, _: s.destinations.delete("whs_1"),
    "deleteWebhookSubscription": lambda s, _: s.webhooks.delete("whs_1"),
    "enableCustomMomentTemplate": lambda s, _: s.moments.templates.enable("pricing_objection"),
    "enableMomentPack": lambda s, _: s.moments.packs.enable("insurance"),
    "endConversation": lambda s, _: s.conversations.end("cnv_1"),
    "evaluateCustomMoment": lambda s, body: s.moments.evaluate("mdef_1", **body),
    "evaluateCustomMomentDraft": lambda s, body: s.moments.evaluate(**body),
    "getConnection": lambda s, _: s.connections.get("con_1"),
    "getConversation": lambda s, _: s.conversations.get("cnv_1"),
    "getCustomMoment": lambda s, _: s.moments.get("mdef_1"),
    "getDestination": lambda s, _: s.destinations.get("whs_1"),
    "getMe": lambda s, _: s.me.get(),
    "getPlan": lambda s, _: s.plan.get(),
    "getWebhookSubscription": lambda s, _: s.webhooks.get("whs_1"),
    "importConversation": lambda s, body: s.conversations.import_transcript(**body),
    "listConnectionEvents": lambda s, _: s.connections.events.list("con_1"),
    "listConnectionPayloads": lambda s, _: s.connections.payloads.list("con_1"),
    "listConnections": lambda s, _: s.connections.list(**PAGE),
    "listConversationDeliveries": lambda s, _: s.conversations.deliveries.list("cnv_1", **PAGE),
    "listConversationMoments": lambda s, _: s.conversations.moments.list("cnv_1", **PAGE),
    "listConversationTurns": lambda s, _: s.conversations.turns.list("cnv_1", **PAGE),
    "listConversations": lambda s, _: s.conversations.list(**PAGE),
    "listCustomMomentFires": lambda s, _: s.moments.fires.list(
        "mdef_1", since=SINCE, version=2, include_shadow=False, **PAGE
    ),
    "listCustomMomentTemplates": lambda s, _: s.moments.templates.list(),
    "listCustomMomentVersions": lambda s, _: s.moments.versions.list("mdef_1", since=SINCE),
    "listCustomMoments": lambda s, _: s.moments.list(**PAGE),
    "listDestinationDeliveries": lambda s, _: s.destinations.deliveries.list("whs_1", **PAGE),
    "listDestinations": lambda s, _: s.destinations.list(**PAGE),
    "listMomentPacks": lambda s, _: s.moments.packs.list(),
    "listOrganizations": lambda s, _: s.organizations.list(),
    "listWebhookDeliveries": lambda s, _: s.webhooks.deliveries.list("whs_1", **PAGE),
    "listWebhookSubscriptions": lambda s, _: s.webhooks.list(**PAGE),
    "openEventStream": lambda s, _: s.events.stream(),
    "openConversationStream": lambda s, _: s.conversations.stream("cnv_1"),
    "promoteCustomMomentVersion": lambda s, _: s.moments.versions.promote("mdef_1", 2),
    "replayDestinationDelivery": lambda s, _: s.destinations.deliveries.replay("whs_1", "whd_1"),
    "replaySkippedDestinationDeliveries": lambda s, _: s.destinations.deliveries.replay_skipped(
        "whs_1"
    ),
    "replaySkippedWebhookDeliveries": lambda s, _: s.webhooks.deliveries.replay_skipped("whs_1"),
    "replayWebhookDelivery": lambda s, _: s.webhooks.deliveries.replay("whs_1", "whd_1"),
    "rerunConnectionPayload": lambda s, _: s.connections.payloads.rerun("con_1", "iwe_1"),
    "rotateConnectionURL": lambda s, _: s.connections.rotate_url("con_1"),
    "rotateWebhookSecret": lambda s, body: s.webhooks.rotate_secret("whs_1", **body),
    "sendConversationBot": lambda s, body: s.conversations.send_bot("cnv_1", **body),
    "shadowCustomMomentVersion": lambda s, _: s.moments.versions.shadow("mdef_1", 2),
    "stopCustomMomentShadow": lambda s, _: s.moments.versions.stop_shadow("mdef_1", 2),
    "testConnection": lambda s, _: s.connections.test("con_1"),
    "testDestination": lambda s, _: s.destinations.test("whs_1"),
    "testWebhookSubscription": lambda s, _: s.webhooks.test("whs_1"),
    "updateConnection": lambda s, body: s.connections.update("con_1", **body),
    "updateCustomMoment": lambda s, body: s.moments.update("mdef_1", **body),
    "updateDestination": lambda s, body: s.destinations.update("whs_1", **body),
    "updateWebhookSubscription": lambda s, body: s.webhooks.update("whs_1", **body),
}


def test_every_operation_has_a_method() -> None:
    assert {operation.id for operation in OPERATIONS} == set(CALLS)


def test_generated_code_is_current() -> None:
    assert stale() == [], "Run python scripts/generate.py"


def dump(result: Any) -> Any:
    """What the API sent, read back from what the SDK made of it."""
    if isinstance(result, SparkleModel):
        return result.model_dump(mode="json", exclude_unset=True)
    if isinstance(result, list):
        return [dump(item) for item in result]
    if result is None:
        return None
    return {"items": dump(result.items), "page_info": dump(result.page_info)}


@pytest.mark.parametrize("full", [True, False], ids=["full", "minimal"])
@pytest.mark.parametrize("operation", OPERATIONS, ids=lambda operation: operation.id)
def test_operation(connect: Connect, operation: Any, full: bool) -> None:
    body = example(operation.body, full=full) if operation.body else {}
    if operation.id == "addConversationTurns":
        body = example(operation.body, full=True)
    events = [example(schema, full=full) for schema in operation.events.values()]
    # A conversation's stream ends with it.
    events.sort(key=lambda event: event["type"] == "conversation.ended")
    if operation.id == "openConversationStream":
        # It leaves out the conversation's metadata, though the spec gives it the webhooks' schemas.
        moment, ended = events
        moment["data"].pop("conversation", None)
        ended["data"]["conversation"]["metadata"] = {}
    frames = [frame(f"{n}-0", sent) for n, sent in enumerate(events)]
    api = MockApi(sse(*frames) if events else ok(full=full))

    result = CALLS[operation.id](connect(api), body)
    if events:
        with result:
            result = list(islice(result, len(events)))

    [sent] = api.sent
    assert sent.operation is operation
    assert sent.query.keys() == operation.query.keys()
    assert (sent.body or {}) == body
    schema = operation.success[1]
    assert dump(result) == (events or (schema and example(schema, full=full)))


def from_the_future(value: Any, schema: dict[str, Any]) -> Any:
    """The value as a newer API could send it: a new field in every object, new enum values."""
    if ref := schema.get("$ref"):
        return from_the_future(value, SCHEMAS[ref.removeprefix(REF_PREFIX)])
    if options := schema.get("anyOf"):
        return from_the_future(value, options[0])
    if isinstance(value, list):
        return [from_the_future(item, schema["items"]) for item in value]
    if isinstance(value, dict) and (properties := schema.get("properties")):
        changed = {field: from_the_future(value[field], properties[field]) for field in value}
        return {**changed, "added_later": {"nested": [1]}}
    return "added_later" if "enum" in schema else value


@pytest.mark.parametrize(
    "operation", [op for op in OPERATIONS if op.success[1]], ids=lambda operation: operation.id
)
def test_reads_what_a_newer_api_sends(connect: Connect, operation: Any) -> None:
    schema = operation.success[1]
    newer = from_the_future(example(schema, full=True), schema)
    api = MockApi(lambda *_: httpx.Response(operation.success[0], json=newer))

    result = CALLS[operation.id](
        connect(api), example(operation.body, full=True) if operation.body else {}
    )

    if "page_info" in newer:
        del newer["added_later"]
    assert dump(result) == newer


@pytest.mark.parametrize("type", [*SPEC["webhooks"], "call.transferred"])
def test_streams_what_a_newer_api_sends(connect: Connect, type: str) -> None:
    known = SPEC["webhooks"].get(type, {"post": {}})["post"].get("requestBody")
    newer = event(type)
    if known:
        newer = from_the_future(newer, known["content"]["application/json"]["schema"])
    newer["type"] = type
    api = MockApi(sse(frame("1-0", newer)), sse(frame("1-0", newer)))

    sparkle = connect(api)

    for stream in (sparkle.conversations.stream("cnv_1"), sparkle.events.stream()):
        with stream:
            received = next(iter(stream))
        assert dump(received) == newer
        assert isinstance(received, UnknownEvent) == (not known)


def test_streams_a_newer_event_that_has_only_a_type(connect: Connect) -> None:
    with connect(MockApi(sse(frame("1-0", {"type": "stream.paused"})))).events.stream() as stream:
        received = next(iter(stream))

    assert isinstance(received, UnknownEvent)
    assert (received.type, received.id, received.data) == ("stream.paused", "", None)
