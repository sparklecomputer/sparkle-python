from __future__ import annotations

import asyncio
import pickle
import re
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from typing import Any

import httpx
import pytest
from conftest import Connect
from mock_api import MockApi, Slow, ok, page, problem, raw

from sparklecomputer import AsyncSparkle, Sparkle, SparkleError, _core, _io

UNAVAILABLE = problem(503, "service.unavailable", retry_after="0")


def turn(n: int) -> dict[str, Any]:
    return {
        "id": f"t_{n}",
        "final": True,
        "speaker": "dana",
        "channel": "remote",
        "start": n,
        "end": n + 1,
        "text": "Can you send the summary to the board by Friday?",
    }


class TestRetries:
    def test_retries_a_5xx_with_the_same_idempotency_key(self, connect: Connect) -> None:
        api = MockApi(UNAVAILABLE, UNAVAILABLE, ok(id="cnv_1"))

        ended = connect(api).conversations.end("cnv_1")

        assert ended.id == "cnv_1"
        assert re.fullmatch(r"[0-9a-f-]{36}", api.sent[0].key)
        assert [sent.key for sent in api.sent] == [api.sent[0].key] * 3

    def test_retries_a_409_for_a_key_still_in_progress_and_no_other(self, connect: Connect) -> None:
        api = MockApi(
            problem(409, "conflict.idempotency_key"),
            ok(),
            problem(409, "conflict.custom_moment_name"),
        )
        sparkle = connect(api)

        sparkle.conversations.end("cnv_1")
        with pytest.raises(SparkleError) as caught:
            sparkle.moments.create(name="pricing_objection", when="x")

        assert api.sent[0].key == api.sent[1].key
        assert (caught.value.status, caught.value.is_retryable) == (409, False)
        assert len(api.sent) == 3

    @pytest.mark.parametrize(
        ("body", "code"),
        [("<html>gateway</html>", "response.invalid_json"), ('{"id": 1}', "response.invalid")],
    )
    def test_does_not_retry_a_success_it_cannot_read(
        self, connect: Connect, body: str, code: str
    ) -> None:
        api = MockApi(raw(200, body, {"X-Request-ID": "req_3"}))

        with pytest.raises(SparkleError) as caught:
            connect(api).conversations.get("cnv_1")

        error = caught.value
        assert (error.status, error.code, error.request_id) == (200, code, "req_3")
        assert not error.is_retryable

    def test_sends_the_callers_key_and_a_fresh_one_on_each_new_call(self, connect: Connect) -> None:
        api = MockApi(ok(), ok(), ok())
        sparkle = connect(api)

        sparkle.conversations.end("cnv_1", idempotency_key="end-cnv_1")
        sparkle.conversations.end("cnv_1")
        sparkle.conversations.end("cnv_1")

        keys = [sent.key for sent in api.sent]
        assert keys[0] == "end-cnv_1"
        assert len(set(keys)) == 3

    def test_retries_a_network_failure_then_gives_up_after_max_retries(
        self, connect: Connect
    ) -> None:
        api = MockApi(httpx.ConnectError("refused"), UNAVAILABLE)

        with pytest.raises(SparkleError) as caught:
            connect(api, max_retries=1).conversations.get("cnv_1")

        assert (caught.value.status, caught.value.is_retryable) == (503, True)
        assert len(api.sent) == 2

    def test_reports_a_request_that_got_no_response(self, connect: Connect) -> None:
        api = MockApi(httpx.ConnectError("refused"))

        with pytest.raises(SparkleError) as caught:
            connect(api, max_retries=0).conversations.get("cnv_1")

        assert (caught.value.status, caught.value.code) == (0, "network.error")
        assert isinstance(caught.value.__cause__, httpx.ConnectError)

    def test_fails_at_once_on_a_4xx_with_the_problems_fields(self, connect: Connect) -> None:
        field = {"field": "title", "message": "too long", "code": "validation.max_length"}
        api = MockApi(
            problem(
                422,
                "validation.max_length",
                type="https://sparkle.ai/errors/validation",
                title="Validation failed",
                detail="title is too long",
                request_id="req_1",
                errors=[field],
            )
        )

        with pytest.raises(SparkleError, match="title is too long") as caught:
            connect(api).conversations.create(title="x")

        # As multiprocessing and task queues do.
        for error in (caught.value, pickle.loads(pickle.dumps(caught.value))):
            assert error.type == "https://sparkle.ai/errors/validation"
            assert error.title == "Validation failed"
            assert (error.status, error.code) == (422, "validation.max_length")
            assert error.detail == "title is too long"
            assert error.request_id == "req_1"
            assert [problem.field for problem in error.errors] == ["title"]
            assert not error.is_retryable

    @pytest.mark.parametrize("body", ["slow down", '["slow down"]', '{"code": 7, "errors": "?"}'])
    def test_does_not_wait_out_a_retry_after_longer_than_a_minute(
        self, connect: Connect, body: str
    ) -> None:
        api = MockApi(raw(429, body, {"Retry-After": "120", "X-Request-ID": "req_9"}))

        with pytest.raises(SparkleError) as caught:
            connect(api).conversations.get("cnv_1")

        error = caught.value
        assert (error.status, error.code, error.retry_after) == (429, "http.429", 120)
        assert (error.detail, error.request_id) == (body, "req_9")

    def test_does_not_follow_a_redirect_with_the_key(self, connect: Connect) -> None:
        redirect = raw(307, "", {"Location": "https://elsewhere.example"})
        sparkle = connect(MockApi(redirect, redirect))

        for call in (sparkle.conversations.get, lambda id: list(sparkle.conversations.stream(id))):
            with pytest.raises(SparkleError) as caught:
                call("cnv_1")
            assert caught.value.code == "http.307"

    def test_takes_a_requests_timeout_over_the_clients(self, connect: Connect) -> None:
        api = MockApi(Slow(5, ok()), Slow(5, ok()))

        for client, call in (({"timeout": 0.01}, {}), ({}, {"timeout": 0.01})):
            with pytest.raises(SparkleError) as caught:
                connect(api, max_retries=0, **client).conversations.get("cnv_1", **call)

            assert (caught.value.status, caught.value.code) == (0, "network.timeout")
            assert caught.value.detail == "The request timed out after 0.01 seconds."
            assert caught.value.is_retryable

    def test_the_sync_client_ends_a_body_that_trickles_past_the_timeout(self) -> None:
        class Trickle(httpx.SyncByteStream):
            def __iter__(self) -> Any:
                while True:
                    _io.sleep(0.01)
                    yield b" "

        transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=Trickle()))
        sparkle = Sparkle("spk_test_key", http_client=httpx.Client(transport=transport))

        with pytest.raises(SparkleError, match="timed out"):
            sparkle.conversations.delete("cnv_1", timeout=0.05)

    def test_reads_both_forms_of_retry_after(self) -> None:
        def retry_after(value: str) -> float | None:
            response = httpx.Response(429, headers={"Retry-After": value})
            return _core.error_from_response(response, b"").retry_after

        now = datetime.now(timezone.utc)
        assert retry_after("3") == 3
        assert 25 < (retry_after(format_datetime(now + timedelta(seconds=30), True)) or 0) <= 30
        assert retry_after(format_datetime(now - timedelta(seconds=30), True)) == 0
        assert retry_after("soon") is None

    def test_backs_off_up_to_8_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("sparklecomputer._core.random.uniform", lambda _, high: high)

        assert [_core.retry_delay(None, n) for n in (0, 1, 2, 4, 5000)] == [0.5, 1, 2, 8, 8]


class TestEvaluate:
    def test_waits_100_seconds_by_default_past_a_shorter_client_timeout(
        self, connect: Connect
    ) -> None:
        api = MockApi(Slow(0.05, ok()))

        result = connect(api, timeout=0.01).moments.evaluate("mdef_1", conversation_id="cnv_1")

        assert result.stats.ms == 7

    def test_never_retries_a_timeout_but_retries_a_5xx(self, connect: Connect) -> None:
        draft = {"definition": {"name": "pricing_objection", "when": "x"}, "turns": [turn(1)]}
        timing_out = MockApi(Slow(5, ok()))
        failing_over = MockApi(UNAVAILABLE, ok())

        with pytest.raises(SparkleError) as caught:
            connect(timing_out).moments.evaluate(**draft, timeout=0.01)
        connect(failing_over).moments.evaluate(**draft)

        assert caught.value.code == "network.timeout"
        assert len(failing_over.sent) == 2


class TestPagination:
    def test_walks_every_page_keeping_the_filters(self, connect: Connect) -> None:
        api = MockApi(
            page([{"moment_id": "mom_1"}, {"moment_id": "mom_2"}], "c2"),
            page([{"moment_id": "mom_3"}], None),
        )

        fires = connect(api).moments.fires.list(
            "mdef_1", since="2026-12-01T00:00:00Z", include_shadow=True, limit=2
        )

        assert [fire.moment_id for fire in fires] == ["mom_1", "mom_2", "mom_3"]
        filters = {"since": "2026-12-01T00:00:00Z", "include_shadow": "true", "limit": "2"}
        assert [sent.query for sent in api.sent] == [filters, {**filters, "cursor": "c2"}]

    def test_pages_by_hand(self, connect: Connect) -> None:
        api = MockApi(page([{"id": "whs_1"}], "c1"), page([{"id": "whs_2"}], None))

        first = connect(api).webhooks.list()
        assert [webhook.id for webhook in first.items] == ["whs_1"]
        assert first.has_next_page()

        second = first.next_page()
        assert [webhook.id for webhook in second.items] == ["whs_2"]
        assert not second.has_next_page()
        with pytest.raises(ValueError, match="last page"):
            second.next_page()
        assert [sent.query for sent in api.sent] == [{}, {"cursor": "c1"}]

    def test_an_async_listing_is_iterated_without_awaiting_it(self) -> None:
        api = MockApi(page([{"id": "cnv_1"}], "c1"), page([{"id": "cnv_2"}], None))

        async def ids() -> list[str]:
            async with httpx.AsyncClient(transport=api) as client:
                sparkle = AsyncSparkle("spk_test_key", http_client=client)
                return [conversation.id async for conversation in sparkle.conversations.list()]

        assert asyncio.run(ids()) == ["cnv_1", "cnv_2"]


class TestRequests:
    def test_sends_turns_in_batches_of_500_each_with_its_own_key(self, connect: Connect) -> None:
        api = MockApi(ok(), ok(), ok())
        turns = [turn(n) for n in range(1001)]

        connect(api).conversations.turns.send("cnv_1", turns, idempotency_key="batch")

        assert [sent.key for sent in api.sent] == ["batch", "batch:1", "batch:2"]
        assert [len(sent.body["turns"]) for sent in api.sent] == [500, 500, 1]
        assert [t for sent in api.sent for t in sent.body["turns"]] == turns

    def test_audio_sessions_are_linear16_by_default(self, connect: Connect) -> None:
        api = MockApi(ok())

        connect(api).conversations.audio.create_session("cnv_1", source="local", sample_rate=48000)

        assert api.sent[0].body == {
            "encoding": "linear16",
            "source": "local",
            "sample_rate": 48000,
        }

    def test_does_not_retry_when_the_deployment_transcribes_no_audio(
        self, connect: Connect
    ) -> None:
        api = MockApi(problem(503, "audio.not_configured", retry_after="0"))

        with pytest.raises(SparkleError) as caught:
            connect(api).conversations.audio.create_session(
                "cnv_1", source="local", sample_rate=48000
            )

        assert not caught.value.is_retryable

    def test_sends_a_datetime_with_its_timezone_and_refuses_one_without(
        self, connect: Connect
    ) -> None:
        api = MockApi(ok())
        sparkle = connect(api)

        sparkle.conversations.create(started_at=datetime(2026, 12, 3, 15, tzinfo=timezone.utc))
        with pytest.raises(ValueError, match="timezone"):
            sparkle.conversations.create(started_at=datetime(2026, 12, 3, 15))

        assert api.sent[0].body == {"started_at": "2026-12-03T15:00:00+00:00"}

    def test_an_update_sends_an_empty_list_and_leaves_out_what_it_is_not_given(
        self, connect: Connect
    ) -> None:
        api = MockApi(ok(), ok())
        sparkle = connect(api)

        sparkle.webhooks.update("whs_1", moment_kinds=[])
        sparkle.webhooks.update("whs_1", is_active=True)

        assert [sent.body for sent in api.sent] == [{"moment_kinds": []}, {"is_active": True}]

    def test_an_id_stays_one_path_segment(self, connect: Connect) -> None:
        api = MockApi(ok())
        sparkle = connect(api)

        sparkle.conversations.get("../me?x=1")
        for id in ("", ".", ".."):
            with pytest.raises(ValueError, match="Invalid id"):
                sparkle.conversations.delete(id)

        assert api.sent[0].operation.id == "getConversation"
        assert api.sent[0].path == "/conversations/../me?x=1"


class TestConfiguration:
    def test_reads_the_environment(self, connect: Connect, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SPARKLE_API_KEY", "spk_test_from_env")
        monkeypatch.setenv("SPARKLE_BASE_URL", "https://sparkle.test/public/v1/")
        api = MockApi(ok())

        connect(api, api_key=None).me.get()

        assert api.sent[0].headers["Host"] == "sparkle.test"
        assert api.sent[0].path == "/me"
        assert api.sent[0].headers["X-API-Key"] == "spk_test_from_env"

    def test_names_the_organization_only_when_given_one(self, connect: Connect) -> None:
        api = MockApi(ok(), ok(), ok())

        connect(api, organization_id="org_1").me.get()
        connect(api, organization_id="").me.get()
        connect(api).me.get()

        named = [sent.headers.get("X-Organization-ID") for sent in api.sent]
        assert named == ["org_1", None, None]

    def test_requires_an_api_key(self) -> None:
        for client in (Sparkle, AsyncSparkle):
            with pytest.raises(ValueError, match="SPARKLE_API_KEY"):
                client()

    def test_closes_its_own_http_client_and_not_the_callers(self) -> None:
        theirs = httpx.Client()
        with Sparkle("spk_test_key", http_client=theirs), Sparkle("spk_test_key") as sparkle:
            own = sparkle._http._client

        assert (theirs.is_closed, own.is_closed) == (False, True)
        theirs.close()

        async def own_async() -> httpx.AsyncClient:
            async with AsyncSparkle("spk_test_key") as sparkle:
                return sparkle._http._client

        assert asyncio.run(own_async()).is_closed
