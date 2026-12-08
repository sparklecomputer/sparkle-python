"""What a type checker makes of the public API. mypy checks this file; nothing runs it."""

from __future__ import annotations

from datetime import datetime

from typing_extensions import assert_type

from sparklecomputer import AsyncPage, AsyncSparkle, Page, Sparkle, webhooks
from sparklecomputer.types import (
    ConversationEndedEvent,
    ConversationListItem,
    CustomMomentEvaluation,
    CustomMomentTemplate,
    Destination,
    Moment,
    MomentConversation,
    MomentDetectedEvent,
    OrganizationReference,
    StreamResetEvent,
    TurnInput,
    UnknownEvent,
)


def sync_client(sparkle: Sparkle) -> None:
    created = sparkle.conversations.create(
        title="Acme renewal", webhook_url="https://example.com/hooks", metadata={"account": 7}
    )
    if created.webhook:
        assert_type(created.webhook.secret, str)
    turn: TurnInput = {
        "id": "t_1",
        "final": True,
        "speaker": "dana",
        "channel": "remote",
        "start": 0,
        "end": 1.5,
        "text": "I'll get the SSO fix out by Friday.",
    }
    assert_type(created.conversation.started_at, datetime)
    sparkle.conversations.turns.send(created.conversation.id, [turn])
    assert_type(sparkle.conversations.list(), Page[ConversationListItem])
    for conversation in sparkle.conversations.list(limit=100):
        assert_type(conversation, ConversationListItem)
    for event in sparkle.conversations.stream("cnv_1"):
        if isinstance(event, MomentDetectedEvent):
            assert_type(event.data.text, str)
    assert_type(sparkle.moments.templates.list(), list[CustomMomentTemplate])
    assert_type(sparkle.moments.evaluate("mdef_1", turns=[turn]), CustomMomentEvaluation)
    assert_type(
        sparkle.moments.evaluate(definition={"name": "x", "when": "y"}, turns=[turn]),
        CustomMomentEvaluation,
    )
    assert_type(sparkle.organizations.list(), Page[OrganizationReference])
    assert_type(
        sparkle.destinations.create(
            url="https://example.com/crm",
            moment_kinds=["decision"],
            headers={"Authorization": "Bearer x"},
        ),
        Destination,
    )


async def async_client(sparkle: AsyncSparkle) -> None:
    assert_type(await sparkle.conversations.list(), AsyncPage[ConversationListItem])
    async for conversation in sparkle.conversations.list(limit=100):
        assert_type(conversation, ConversationListItem)
    async with sparkle.conversations.stream("cnv_1") as stream:
        async for event in stream:
            assert_type(event.id, str)
            match event:
                case ConversationEndedEvent(data=ended):
                    assert_type(ended.summary.moments_count, int)
                case UnknownEvent():
                    assert_type(event.type, str)
    assert_type(await sparkle.organizations.list(), AsyncPage[OrganizationReference])


def organization(sparkle: Sparkle) -> None:
    for event in sparkle.events.stream():
        if not isinstance(event, StreamResetEvent):
            assert_type(event.id, str)


def webhook(body: bytes, headers: dict[str, str]) -> None:
    event = webhooks.verify(body, headers, "whsec_x")
    if isinstance(event, MomentDetectedEvent):
        assert_type(event.data.turn_ids, list[str])
        assert_type(event.data.conversation, MomentConversation | None)
        _moment: Moment = event.data
