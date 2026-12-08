"""The API's resources, one class per path prefix, each method one operation of the spec.

To add an operation: write its method here, run scripts/generate.py, and add a call to
tests/test_operations.py, which fails until every operation of the spec has one.
"""

from __future__ import annotations

import builtins
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, overload

from pydantic import TypeAdapter
from typing_extensions import Unpack

from .._core import decode_event, decode_stream_event, no_content
from .._pages import AsyncPager
from ..types import (
    AudioSession,
    AuthenticatedPrincipal,
    Connection,
    ConnectionEventList,
    ConnectionPayloadList,
    ConnectionTestResult,
    Conversation,
    ConversationBot,
    ConversationDelivery,
    ConversationListItem,
    CreateAudioSessionParams,
    CreateConnectionParams,
    CreateConversationParams,
    CreateCustomMomentParams,
    CreatedConnection,
    CreatedConversation,
    CreateDestinationParams,
    CreateWebhookParams,
    CustomMoment,
    CustomMomentEvaluation,
    CustomMomentFire,
    CustomMomentTemplate,
    CustomMomentVersions,
    Destination,
    EnabledMomentPack,
    EvaluateCustomMomentDraftParams,
    EvaluateCustomMomentParams,
    Event,
    ImportConversationParams,
    ImportedConversation,
    Moment,
    MomentPackList,
    OrganizationReference,
    PlanOverview,
    ReplayedSkippedDeliveries,
    RotatedWebhookSecret,
    RotateWebhookSecretParams,
    SendBotParams,
    StreamEvent,
    TestWebhookResult,
    Turn,
    TurnInput,
    UpdateConnectionParams,
    UpdateCustomMomentParams,
    UpdateDestinationParams,
    UpdateWebhookParams,
    WebhookCreated,
    WebhookDelivery,
    WebhookSubscription,
)
from ._http import AsyncHttpClient
from ._stream import AsyncStream

# The API's cap on one request's turns.
TURNS_PER_REQUEST = 500

# Above the 90 seconds the API gives one evaluation.
EVALUATE_TIMEOUT = 100.0

_TEMPLATES = TypeAdapter(list[CustomMomentTemplate])


class AsyncResource:
    def __init__(self, http: AsyncHttpClient) -> None:
        self._http = http


class AsyncConversations(AsyncResource):
    def __init__(self, http: AsyncHttpClient) -> None:
        super().__init__(http)
        self.turns = AsyncConversationTurns(http)
        self.moments = AsyncConversationMoments(http)
        self.audio = AsyncConversationAudio(http)
        self.deliveries = AsyncConversationDeliveries(http)

    async def create(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateConversationParams],
    ) -> CreatedConversation:
        """Starts a live conversation.

        Each vendor in `receivers` gets a receiver path, and a `webhook_url` its signing secret,
        both shown only in this response.
        """
        return await self._http.request(
            "POST",
            "/conversations",
            CreatedConversation.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def import_transcript(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[ImportConversationParams],
    ) -> ImportedConversation:
        """Creates a conversation from a whole transcript, run through the same gate as a live one.

        It answers at once, processing; the moments arrive on the stream and the webhooks.
        """
        return await self._http.request(
            "POST",
            "/conversations/import",
            ImportedConversation.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get(self, conversation_id: str, *, timeout: float | None = None) -> Conversation:
        return await self._http.request(
            "GET",
            "/conversations/{id}",
            Conversation.model_validate,
            ids={"id": conversation_id},
            timeout=timeout,
        )

    def list(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[ConversationListItem]:
        """Newest first, `limit` a page, up to 100; 10 when absent."""
        return self._http.list(
            "/conversations", ConversationListItem, limit=limit, cursor=cursor, timeout=timeout
        )

    async def end(
        self,
        conversation_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> Conversation:
        """Stops taking turns; the pending moments still arrive within seconds."""
        return await self._http.request(
            "POST",
            "/conversations/{id}/end",
            Conversation.model_validate,
            ids={"id": conversation_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete(self, conversation_id: str, *, timeout: float | None = None) -> None:
        """Erases the conversation with its turns, moments and the webhook deliveries carrying
        them.
        """
        await self._http.request(
            "DELETE",
            "/conversations/{id}",
            no_content,
            ids={"id": conversation_id},
            timeout=timeout,
        )

    async def send_bot(
        self,
        conversation_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[SendBotParams],
    ) -> ConversationBot:
        """Sends a bot to the Zoom, Google Meet or Microsoft Teams meeting at `meeting_url`.

        Once someone admits it, its transcript becomes the conversation's turns, and the
        conversation ends once it leaves. Recording consent is yours to get.
        """
        return await self._http.request(
            "POST",
            "/conversations/{id}/bot",
            ConversationBot.model_validate,
            ids={"id": conversation_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    def stream(
        self,
        conversation_id: str,
        *,
        last_event_id: str | None = None,
        idle_timeout: float | None = 90.0,
        close_on_end: bool = True,
    ) -> AsyncStream[Event]:
        """Follows the conversation's events as they happen, the moments already let go first, until
        `conversation.ended`:

        ```python
        async for event in sparkle.conversations.stream(conversation_id):
            if isinstance(event, MomentDetectedEvent):
                print(event.data.kind, event.data.text)
        ```

        The conversation's metadata is left out, since you may relay this stream to a web page: a
        moment has no `data.conversation`, and the conversation in `conversation.ended` has empty
        `metadata`. Webhooks and `events.stream` carry it.

        Args:
            last_event_id: Resume after this event: a previous stream's `last_event_id`.
            idle_timeout: Reconnect when nothing arrives for this many seconds, which catches a
                connection that died without closing. The default is three of the API's 30-second
                heartbeats; None turns it off.
            close_on_end: End the loop after `conversation.ended`.
        """
        return AsyncStream(
            self._http,
            "/conversations/{id}/stream",
            decode_event,
            ids={"id": conversation_id},
            last_event_id=last_event_id,
            idle_timeout=idle_timeout,
            close_on_end=close_on_end,
        )


class AsyncConversationTurns(AsyncResource):
    async def send(
        self,
        conversation_id: str,
        turns: Sequence[TurnInput],
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> None:
        """Sends turns under the turn contract, in requests of up to 500, one after another.

        A turn sent again under the same `id` replaces it, so sending a batch twice is safe. With an
        `idempotency_key`, requests after the first send it suffixed with `:1`, `:2` and so on.
        """
        for batch, start in enumerate(range(0, len(turns), TURNS_PER_REQUEST)):
            key = f"{idempotency_key}:{batch}" if idempotency_key and batch else idempotency_key
            await self._http.request(
                "POST",
                "/conversations/{id}/turns",
                no_content,
                ids={"id": conversation_id},
                body={"turns": turns[start : start + TURNS_PER_REQUEST]},
                idempotency_key=key,
                timeout=timeout,
            )

    def list(
        self,
        conversation_id: str,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[Turn]:
        """The stored turns, partial ones included, in start order."""
        return self._http.list(
            "/conversations/{id}/turns",
            Turn,
            ids={"id": conversation_id},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )


class AsyncConversationMoments(AsyncResource):
    def list(
        self,
        conversation_id: str,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[Moment]:
        """In the order they were let go."""
        return self._http.list(
            "/conversations/{id}/moments",
            Moment,
            ids={"id": conversation_id},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )


class AsyncConversationAudio(AsyncResource):
    async def create_session(
        self,
        conversation_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateAudioSessionParams],
    ) -> AudioSession:
        """Grants a WebSocket that streams one source of the conversation's audio, for your backend
        to hand to the browser that captures it.

        Its `url` opens the socket once, within a minute, with no API key, so mint one for every
        connection, reconnects included. A source already streaming answers 409
        `conflict.audio_source_streaming`. `encoding` is `linear16`, the only one, when left out.
        """
        return await self._http.request(
            "POST",
            "/conversations/{id}/audio-sessions",
            AudioSession.model_validate,
            ids={"id": conversation_id},
            body={"encoding": "linear16", **params},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncConversationDeliveries(AsyncResource):
    def list(
        self,
        conversation_id: str,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[ConversationDelivery]:
        """The webhook deliveries of the conversation's events, newest first: to the organization's
        subscriptions and to its own webhook.
        """
        return self._http.list(
            "/conversations/{id}/deliveries",
            ConversationDelivery,
            ids={"id": conversation_id},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )


class AsyncMoments(AsyncResource):
    """Custom moments: moment types written in plain English."""

    def __init__(self, http: AsyncHttpClient) -> None:
        super().__init__(http)
        self.templates = AsyncMomentTemplates(http)
        self.packs = AsyncMomentPacks(http)
        self.versions = AsyncMomentVersions(http)
        self.fires = AsyncMomentFires(http)

    async def create(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateCustomMomentParams],
    ) -> CustomMoment:
        """Defines a custom moment, a draft at version 1 until an update makes it live."""
        return await self._http.request(
            "POST",
            "/moments",
            CustomMoment.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get(self, moment_id: str, *, timeout: float | None = None) -> CustomMoment:
        return await self._http.request(
            "GET",
            "/moments/{id}",
            CustomMoment.model_validate,
            ids={"id": moment_id},
            timeout=timeout,
        )

    def list(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[CustomMoment]:
        """Newest first."""
        return self._http.list(
            "/moments", CustomMoment, limit=limit, cursor=cursor, timeout=timeout
        )

    async def update(
        self,
        moment_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[UpdateCustomMomentParams],
    ) -> CustomMoment:
        """Pass only the fields to change; `status="live"` makes it run on conversations."""
        return await self._http.request(
            "PUT",
            "/moments/{id}",
            CustomMoment.model_validate,
            ids={"id": moment_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete(self, moment_id: str, *, timeout: float | None = None) -> None:
        """Deletes it and its versions. The moments it detected keep its name as their kind."""
        await self._http.request(
            "DELETE", "/moments/{id}", no_content, ids={"id": moment_id}, timeout=timeout
        )

    @overload
    async def evaluate(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float = EVALUATE_TIMEOUT,
        **params: Unpack[EvaluateCustomMomentDraftParams],
    ) -> CustomMomentEvaluation: ...

    @overload
    async def evaluate(
        self,
        moment_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float = EVALUATE_TIMEOUT,
        **params: Unpack[EvaluateCustomMomentParams],
    ) -> CustomMomentEvaluation: ...

    async def evaluate(
        self,
        moment_id: str | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float = EVALUATE_TIMEOUT,
        **params: Any,
    ) -> CustomMomentEvaluation:
        """Runs a custom moment over up to 1,000 turns, or a stored conversation's, as it would run
        live: an unsaved `definition`, or a saved one by id, its current version or `version`. With
        `expected`, the result scores it against those turn ids.

        A timeout is never retried: the timed-out run may still be going, and a retry with its
        Idempotency-Key would only conflict with it. Other retryable failures retry as usual.
        """
        ids: Mapping[str, str] = {} if moment_id is None else {"id": moment_id}
        return await self._http.request(
            "POST",
            "/moments/evaluate" if moment_id is None else "/moments/{id}/evaluate",
            CustomMomentEvaluation.model_validate,
            ids=ids,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
            retry_timeout=False,
        )


class AsyncMomentVersions(AsyncResource):
    """A custom moment's versions. An edit makes a draft version; run it in shadow beside the live
    one to compare what each detects, then promote it.
    """

    async def list(
        self,
        moment_id: str,
        *,
        since: datetime | str | None = None,
        timeout: float | None = None,
    ) -> CustomMomentVersions:
        """Every version, newest first, with the moments each detected since `since` (a week ago
        when absent), and the shadow compared with the live version while one runs.
        """
        return await self._http.request(
            "GET",
            "/moments/{id}/versions",
            CustomMomentVersions.model_validate,
            ids={"id": moment_id},
            query={"since": since},
            timeout=timeout,
        )

    async def shadow(
        self,
        moment_id: str,
        n: int,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> CustomMoment:
        """Runs version `n` beside the live one on live conversations. Its moments are kept for the
        comparison and never sent to streams or webhooks.
        """
        return await self._http.request(
            "POST",
            "/moments/{id}/versions/{n}/shadow",
            CustomMoment.model_validate,
            ids={"id": moment_id, "n": n},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def stop_shadow(self, moment_id: str, n: int, *, timeout: float | None = None) -> None:
        """Stops version `n` running in shadow without promoting it: it returns to draft, and the
        moments it already detected stay for the comparison. Stopping a version not in shadow
        changes nothing.
        """
        await self._http.request(
            "DELETE",
            "/moments/{id}/versions/{n}/shadow",
            no_content,
            ids={"id": moment_id, "n": n},
            timeout=timeout,
        )

    async def promote(
        self,
        moment_id: str,
        n: int,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> CustomMoment:
        """Makes version `n` the live one: the previous live version is archived and a shadow
        ends.
        """
        return await self._http.request(
            "POST",
            "/moments/{id}/versions/{n}/promote",
            CustomMoment.model_validate,
            ids={"id": moment_id, "n": n},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncMomentFires(AsyncResource):
    """Where a custom moment fired, across the organization's conversations."""

    def list(
        self,
        moment_id: str,
        *,
        since: datetime | str | None = None,
        version: int | None = None,
        include_shadow: bool | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[CustomMomentFire]:
        """The moments it detected since `since` (a week ago when absent), newest first: the ones it
        sent, plus with `include_shadow` those a version in shadow detected. `version` keeps one
        version's.
        """
        return self._http.list(
            "/moments/{id}/fires",
            CustomMomentFire,
            ids={"id": moment_id},
            query={"since": since, "version": version, "include_shadow": include_shadow},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )


class AsyncMomentTemplates(AsyncResource):
    async def list(self, *, timeout: float | None = None) -> builtins.list[CustomMomentTemplate]:
        """The ready-made custom moments, each with the organization's own once it has one. When
        `included_in_plan` is false, your plan can't enable it and its wording comes empty;
        `description` and `example` still say what it catches.
        """
        return await self._http.request(
            "GET", "/moments/templates", _TEMPLATES.validate_python, timeout=timeout
        )

    async def enable(
        self,
        name: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> CustomMoment:
        """Creates the organization's custom moment from a template, live at once. One your plan
        doesn't include is refused with `plan.capability_required`.
        """
        return await self._http.request(
            "POST",
            "/moments/templates/{key}/enable",
            CustomMoment.model_validate,
            ids={"key": name},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncMomentPacks(AsyncResource):
    """Sets of ready-made custom moments for one kind of call, enabled together."""

    async def list(self, *, timeout: float | None = None) -> MomentPackList:
        """Every pack with its moments, each with the organization's own once it has one.
        A pack's `included_in_plan` says whether your plan can enable it.
        """
        return await self._http.request(
            "GET", "/moments/packs", MomentPackList.model_validate, timeout=timeout
        )

    async def enable(
        self,
        name: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> EnabledMomentPack:
        """Creates the pack's custom moments the organization doesn't have yet, live at once. Those
        it has are left as they are, even when draft or disabled, and listed in `kept`.

        When the new ones don't all fit in your plan, or in the 25 an organization can have live,
        none is created and the error says how many are too many. The `meetings` pack is on every
        plan; the others need a paid one, and are refused with `plan.capability_required` on Free.
        """
        return await self._http.request(
            "POST",
            "/moments/packs/{name}/enable",
            EnabledMomentPack.model_validate,
            ids={"name": name},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncWebhooks(AsyncResource):
    """Webhook subscriptions. `sparklecomputer.webhooks.verify` checks what they deliver."""

    def __init__(self, http: AsyncHttpClient) -> None:
        super().__init__(http)
        self.deliveries = AsyncWebhookDeliveries(http)

    async def create(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateWebhookParams],
    ) -> WebhookCreated:
        """Subscribes a URL and sends it a webhook.ping. The signing `secret` is shown only here."""
        return await self._http.request(
            "POST",
            "/webhooks",
            WebhookCreated.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get(self, webhook_id: str, *, timeout: float | None = None) -> WebhookSubscription:
        return await self._http.request(
            "GET",
            "/webhooks/{id}",
            WebhookSubscription.model_validate,
            ids={"id": webhook_id},
            timeout=timeout,
        )

    def list(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[WebhookSubscription]:
        """The organization's subscriptions; a conversation's own webhook is not among them."""
        return self._http.list(
            "/webhooks", WebhookSubscription, limit=limit, cursor=cursor, timeout=timeout
        )

    async def update(
        self,
        webhook_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[UpdateWebhookParams],
    ) -> WebhookSubscription:
        """Pass only the fields to change; a new URL gets a webhook.ping."""
        return await self._http.request(
            "PUT",
            "/webhooks/{id}",
            WebhookSubscription.model_validate,
            ids={"id": webhook_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete(self, webhook_id: str, *, timeout: float | None = None) -> None:
        """Pending deliveries are no longer sent."""
        await self._http.request(
            "DELETE", "/webhooks/{id}", no_content, ids={"id": webhook_id}, timeout=timeout
        )

    async def rotate_secret(
        self,
        webhook_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[RotateWebhookSecretParams],
    ) -> RotatedWebhookSecret:
        """Replaces the signing secret; the new one is shown only here. The old one keeps signing
        beside it for `expires_in` seconds, a day when left out; 0 retires it at once, as after a
        leak.
        """
        return await self._http.request(
            "POST",
            "/webhooks/{id}/rotate-secret",
            RotatedWebhookSecret.model_validate,
            ids={"id": webhook_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def test(
        self,
        webhook_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> TestWebhookResult:
        """Delivers a webhook.ping now and returns what the URL answered."""
        return await self._http.request(
            "POST",
            "/webhooks/{id}/test",
            TestWebhookResult.model_validate,
            ids={"id": webhook_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncWebhookDeliveries(AsyncResource):
    def list(
        self,
        webhook_id: str,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[WebhookDelivery]:
        """One subscription's deliveries, newest first."""
        return self._http.list(
            "/webhooks/{id}/deliveries",
            WebhookDelivery,
            ids={"id": webhook_id},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )

    async def replay(
        self,
        webhook_id: str,
        delivery_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> WebhookDelivery:
        """Sends a delivery's payload again, to the subscription's current URL, as a new delivery
        whose `replay_of` names the original.
        """
        return await self._http.request(
            "POST",
            "/webhooks/{id}/deliveries/{deliveryId}/replay",
            WebhookDelivery.model_validate,
            ids={"id": webhook_id, "deliveryId": delivery_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def replay_skipped(
        self,
        webhook_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> ReplayedSkippedDeliveries:
        """Replays, oldest first, up to 500 of the deliveries skipped while the subscription was
        paused, each as a new delivery whose `replay_of` names it.

        Call again while `has_more`; a skipped delivery already replayed is left out, so a second
        call replays only the rest. Like any replay, each is sent even while the subscription is
        paused: fix the endpoint and re-enable it first.
        """
        return await self._http.request(
            "POST",
            "/webhooks/{id}/deliveries/replay-skipped",
            ReplayedSkippedDeliveries.model_validate,
            ids={"id": webhook_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncDestinations(AsyncResource):
    """Where moments go without a server in between: Slack, Zapier, n8n, or any API that takes a
    JSON request.
    """

    def __init__(self, http: AsyncHttpClient) -> None:
        super().__init__(http)
        self.deliveries = AsyncDestinationDeliveries(http)

    async def create(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateDestinationParams],
    ) -> Destination:
        """Sends each moment of the kinds in `moment_kinds` to `url`, in the JSON the other system
        expects. Nothing is sent until a moment matches; `test` tries it now.

        Requests are not signed. Each carries your `headers` and an `Idempotency-Key`, the same on
        every attempt, to drop repeats by. `webhooks.create` sends signed events to your own backend
        instead.
        """
        return await self._http.request(
            "POST",
            "/destinations",
            Destination.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get(self, destination_id: str, *, timeout: float | None = None) -> Destination:
        """One destination; a webhook's ID works too."""
        return await self._http.request(
            "GET",
            "/destinations/{id}",
            Destination.model_validate,
            ids={"id": destination_id},
            timeout=timeout,
        )

    def list(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[Destination]:
        """The organization's destinations, newest first. Its webhooks are among them, with the
        `kind` `webhook`.
        """
        return self._http.list(
            "/destinations", Destination, limit=limit, cursor=cursor, timeout=timeout
        )

    async def update(
        self,
        destination_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[UpdateDestinationParams],
    ) -> Destination:
        """Pass only the fields to change. New `headers` replace all the current ones, and `{}`
        removes them. A webhook is changed with `webhooks.update`.
        """
        return await self._http.request(
            "PUT",
            "/destinations/{id}",
            Destination.model_validate,
            ids={"id": destination_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete(self, destination_id: str, *, timeout: float | None = None) -> None:
        """Deletes it with its headers and deliveries. Pending deliveries are no longer sent. A
        webhook is deleted with `webhooks.delete`.
        """
        await self._http.request(
            "DELETE", "/destinations/{id}", no_content, ids={"id": destination_id}, timeout=timeout
        )

    async def test(
        self,
        destination_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> TestWebhookResult:
        """Sends it a made-up moment now, switched on or not, and returns what it answered. On
        Slack, a message appears in the channel.
        """
        return await self._http.request(
            "POST",
            "/destinations/{id}/test",
            TestWebhookResult.model_validate,
            ids={"id": destination_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncDestinationDeliveries(AsyncResource):
    def list(
        self,
        destination_id: str,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[WebhookDelivery]:
        """What a destination was sent, newest first: each delivery's `body` is the JSON sent, and
        `response_body` the answer or why it failed.
        """
        return self._http.list(
            "/destinations/{id}/deliveries",
            WebhookDelivery,
            ids={"id": destination_id},
            limit=limit,
            cursor=cursor,
            timeout=timeout,
        )

    async def replay(
        self,
        destination_id: str,
        delivery_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> WebhookDelivery:
        """Sends a delivery's JSON again, to the destination's current URL and even while it is off,
        as a new delivery whose `replay_of` names the original.

        One that was never sent, as when a piece of metadata was missing, uses the destination's
        current body.
        """
        return await self._http.request(
            "POST",
            "/destinations/{id}/deliveries/{deliveryId}/replay",
            WebhookDelivery.model_validate,
            ids={"id": destination_id, "deliveryId": delivery_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def replay_skipped(
        self,
        destination_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> ReplayedSkippedDeliveries:
        """Replays, oldest first, up to 500 of the deliveries skipped while Sparkle had the
        destination paused, each as a new delivery whose `replay_of` names it.

        Call again while `has_more`; a skipped delivery already replayed is left out. Each is sent
        even while the destination is paused: fix it and turn it back on first.
        """
        return await self._http.request(
            "POST",
            "/destinations/{id}/deliveries/replay-skipped",
            ReplayedSkippedDeliveries.model_validate,
            ids={"id": destination_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncConnections(AsyncResource):
    """Standing links to transcript vendors: one receiver URL each, every call to it a conversation
    of its own.
    """

    def __init__(self, http: AsyncHttpClient) -> None:
        super().__init__(http)
        self.events = AsyncConnectionEvents(http)
        self.payloads = AsyncConnectionPayloads(http)

    async def create(
        self,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[CreateConnectionParams],
    ) -> CreatedConnection:
        """Sets up a connection. Its `receiver_url`, to give the vendor, and a signed webhook
        connection's `signing_secret` are shown only here.
        """
        return await self._http.request(
            "POST",
            "/connections",
            CreatedConnection.model_validate,
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def get(self, connection_id: str, *, timeout: float | None = None) -> Connection:
        return await self._http.request(
            "GET",
            "/connections/{id}",
            Connection.model_validate,
            ids={"id": connection_id},
            timeout=timeout,
        )

    def list(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        timeout: float | None = None,
    ) -> AsyncPager[Connection]:
        """Newest first."""
        return self._http.list(
            "/connections", Connection, limit=limit, cursor=cursor, timeout=timeout
        )

    async def update(
        self,
        connection_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        **params: Unpack[UpdateConnectionParams],
    ) -> Connection:
        """Pass only the fields to change. New `credentials` replace the stored ones, and `{}`
        removes them.
        """
        return await self._http.request(
            "PATCH",
            "/connections/{id}",
            Connection.model_validate,
            ids={"id": connection_id},
            body=params,
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def delete(self, connection_id: str, *, timeout: float | None = None) -> None:
        """Its URL stops at once; the conversations its calls created stay."""
        await self._http.request(
            "DELETE", "/connections/{id}", no_content, ids={"id": connection_id}, timeout=timeout
        )

    async def rotate_url(
        self,
        connection_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> CreatedConnection:
        """Gives it a new `receiver_url`, shown only here. The old URL stops at once."""
        return await self._http.request(
            "POST",
            "/connections/{id}/rotate-url",
            CreatedConnection.model_validate,
            ids={"id": connection_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )

    async def test(
        self,
        connection_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> ConnectionTestResult:
        """Sends a sample call of its vendor through its URL. The call becomes a test conversation,
        whatever the connection's environment.
        """
        return await self._http.request(
            "POST",
            "/connections/{id}/test",
            ConnectionTestResult.model_validate,
            ids={"id": connection_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncConnectionEvents(AsyncResource):
    async def list(
        self, connection_id: str, *, timeout: float | None = None
    ) -> ConnectionEventList:
        """The latest 50 requests to its URL that carried a call's turns or its end, newest first,
        and why each was refused, if it was. Not paged.
        """
        return await self._http.request(
            "GET",
            "/connections/{id}/events",
            ConnectionEventList.model_validate,
            ids={"id": connection_id},
            timeout=timeout,
        )


class AsyncConnectionPayloads(AsyncResource):
    async def list(
        self, connection_id: str, *, timeout: float | None = None
    ) -> ConnectionPayloadList:
        """What a webhook connection kept of the last 24 hours' requests, up to the latest 50,
        newest first, with the first 2 KB of each body. Not paged.
        """
        return await self._http.request(
            "GET",
            "/connections/{id}/payloads",
            ConnectionPayloadList.model_validate,
            ids={"id": connection_id},
            timeout=timeout,
        )

    async def rerun(
        self,
        connection_id: str,
        payload_id: str,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
    ) -> ConnectionTestResult:
        """Runs a kept payload through the connection again, as if it had just arrived. A whole
        transcript whose call already has a conversation imports nothing again.
        """
        return await self._http.request(
            "POST",
            "/connections/{id}/payloads/{payload_id}/rerun",
            ConnectionTestResult.model_validate,
            ids={"id": connection_id, "payload_id": payload_id},
            idempotency_key=idempotency_key,
            timeout=timeout,
        )


class AsyncEvents(AsyncResource):
    """The events of the whole organization."""

    def stream(
        self,
        *,
        last_event_id: str | None = None,
        idle_timeout: float | None = 90.0,
    ) -> AsyncStream[StreamEvent]:
        """Follows the events of every test conversation in the organization, as a test webhook
        subscribed to `*` would get them, from now on and for as long as you read:

        ```python
        async for event in sparkle.events.stream():
            if isinstance(event, StreamResetEvent):
                ...  # events were missed: list what you need to catch up
            elif isinstance(event, MomentDetectedEvent):
                print(event.data.conversation_id, event.data.text)
        ```

        It is for development: a live key is refused with 403 `forbidden.event_stream_live_key`. In
        production, receive webhooks, which are stored and retried.

        The API holds events for up to 15 minutes after a connection drops. When some not received
        yet are gone, it sends a StreamResetEvent and goes on. A long outage on Sparkle's side can
        lose events without one.

        An organization can have 25 of these streams open at once. One more keeps trying to connect
        until another closes.

        Args:
            last_event_id: Resume after this event: a previous stream's `last_event_id`.
            idle_timeout: As for `conversations.stream`.
        """
        return AsyncStream(
            self._http,
            "/events/stream",
            decode_stream_event,
            last_event_id=last_event_id,
            idle_timeout=idle_timeout,
            close_on_end=False,
        )


class AsyncMe(AsyncResource):
    async def get(self, *, timeout: float | None = None) -> AuthenticatedPrincipal:
        """The API key in use, with the company and organization it acts in."""
        return await self._http.request(
            "GET", "/me", AuthenticatedPrincipal.model_validate, timeout=timeout
        )


class AsyncOrganizations(AsyncResource):
    def list(self, *, timeout: float | None = None) -> AsyncPager[OrganizationReference]:
        """The organizations you can use, by name, all in one page. An API key gets its own."""
        return self._http.list(
            "/organizations", OrganizationReference, limit=None, cursor=None, timeout=timeout
        )


class AsyncPlan(AsyncResource):
    async def get(self, *, timeout: float | None = None) -> PlanOverview:
        """The company's plan, its limits, what it includes, and the usage counted against them."""
        return await self._http.request(
            "GET", "/plan", PlanOverview.model_validate, timeout=timeout
        )
