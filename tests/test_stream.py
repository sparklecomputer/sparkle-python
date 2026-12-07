from __future__ import annotations

from itertools import islice

import pytest
from conftest import Connect
from mock_api import MockApi, event, frame, problem, raw, sse

from sparklecomputer import SparkleError
from sparklecomputer._sse import ServerSentEvent, ServerSentEventParser
from sparklecomputer.types import StreamResetEvent

PING = "webhook.ping"


def parse(*chunks: str | bytes) -> list[ServerSentEvent]:
    parser = ServerSentEventParser()
    return [
        event
        for chunk in chunks
        for event in parser.feed(chunk.encode() if isinstance(chunk, str) else chunk)
    ]


class TestParser:
    def test_reassembles_events_split_mid_field_and_mid_character(self) -> None:
        cafe = "data: café\n\n".encode()
        split = cafe.index(0xC3) + 1

        events = parse(
            "id: 1-",
            "0\nev",
            "ent: moment.detected\nda",
            "ta: {}\n",
            "\n",
            cafe[:split],
            cafe[split:],
        )

        assert events == [
            ("1-0", "moment.detected", "{}", None),
            ("1-0", "message", "café", None),
        ]

    def test_accepts_crlf_cr_and_lf_a_crlf_split_between_chunks_included(self) -> None:
        events = parse("data: a\r", "\n\r\n", "data: b\r\rdata: c\n\n", "data: d\r", "\r")

        assert [event.data for event in events] == ["a", "b", "c", "d"]

    def test_splits_only_on_those(self) -> None:
        assert parse("data: a\u0085b\vc\x0cd\n\n")[0].data == "a\u0085b\vc\x0cd"

    def test_joins_multi_line_data_and_keeps_a_values_other_spaces(self) -> None:
        assert parse('data: {\ndata:  "a": 1\ndata\ndata: }\n\n')[0].data == '{\n "a": 1\n\n}'

    def test_skips_comments_a_bom_and_blocks_without_data_and_keeps_the_last_id(self) -> None:
        events = parse(
            "﻿: connected\n\n", "id: 7-0\nretry: 250\n\n", ": heartbeat\n\n", "data: x\n\n"
        )

        assert events == [("7-0", "message", None, 250), ("7-0", "message", "x", None)]

    def test_drops_an_event_the_stream_ends_before_finishing(self) -> None:
        assert len(parse("data: done\n\n", "data: cut off")) == 1


class TestStream:
    def test_reconnects_after_the_stream_drops_resuming_after_the_last_event(
        self, connect: Connect
    ) -> None:
        api = MockApi(
            sse(": connected\n\nretry: 0\n\n", frame("1-0", event(PING, "evt_1"))),
            problem(503, "service.unavailable", retry_after="0"),
            sse(frame("2-0", event(PING, "evt_2")), keep_open=True),
        )

        stream = connect(api).conversations.stream("cnv_1")
        received = [next(iter(stream)).id, next(iter(stream)).id]
        stream.close()

        assert received == ["evt_1", "evt_2"]
        assert stream.last_event_id == "2-0"
        assert [sent.headers.get("Last-Event-ID") for sent in api.sent] == [None, "1-0", "1-0"]
        assert api.sent[2].closed

    def test_resumes_from_the_event_it_is_given_and_closes_after_a_break(
        self, connect: Connect
    ) -> None:
        api = MockApi(sse(frame("5-0", event(PING, "evt_5")), keep_open=True))

        with connect(api).conversations.stream("cnv_1", last_event_id="4-0") as stream:
            for received in stream:
                assert received.id == "evt_5"
                break

        assert api.sent[0].headers["Last-Event-ID"] == "4-0"
        assert api.sent[0].closed

    def test_names_the_organization_only_when_given_one(self, connect: Connect) -> None:
        ended = sse(frame("1-0", event("conversation.ended")))
        api = MockApi(ended, ended)

        list(connect(api, organization_id="org_1").conversations.stream("cnv_1"))
        list(connect(api).conversations.stream("cnv_1"))

        named = [sent.headers.get("X-Organization-ID") for sent in api.sent]
        assert named == ["org_1", None]

    def test_raises_a_refusal_instead_of_reconnecting(self, connect: Connect) -> None:
        api = MockApi(
            problem(404, "not_found.conversation"),
            sse("retry: 0\n\n", frame("1-0", event(PING, "evt_1"))),
            problem(401, "auth.invalid_api_key"),
        )
        sparkle = connect(api)

        with pytest.raises(SparkleError) as missing:
            list(sparkle.conversations.stream("cnv_missing"))
        received = []
        with pytest.raises(SparkleError) as revoked:
            for item in sparkle.conversations.stream("cnv_1"):
                received.append(item.id)

        assert (missing.value.status, missing.value.code) == (404, "not_found.conversation")
        assert (received, revoked.value.status) == (["evt_1"], 401)
        assert len(api.sent) == 3

    def test_reconnects_after_idle_timeout_of_silence(self, connect: Connect) -> None:
        api = MockApi(
            sse("retry: 0\n\n", frame("1-0", event(PING, "evt_1")), keep_open=True),
            sse(frame("2-0", event("conversation.ended", "evt_2")), keep_open=True),
        )

        received = [
            item.id for item in connect(api).conversations.stream("cnv_1", idle_timeout=0.02)
        ]

        assert received == ["evt_1", "evt_2"]
        assert api.sent[0].closed
        assert api.sent[1].headers["Last-Event-ID"] == "1-0"

    def test_ends_after_conversation_ended_unless_told_not_to(self, connect: Connect) -> None:
        frames = [frame("1-0", event(PING, "evt_1")), frame("2-0", event("conversation.ended"))]
        api = MockApi(
            sse(*frames, keep_open=True),
            sse(*frames, frame("3-0", event(PING, "evt_3")), keep_open=True),
        )
        sparkle = connect(api)

        ended = [item.type for item in sparkle.conversations.stream("cnv_1")]
        with sparkle.conversations.stream("cnv_1", close_on_end=False) as stream:
            events = iter(stream)
            kept = [next(events).type for _ in range(3)]

        assert ended == [PING, "conversation.ended"]
        assert kept == [PING, "conversation.ended", PING]
        assert [sent.closed for sent in api.sent] == [True, True]

    def test_counts_only_whole_events_as_received(self, connect: Connect) -> None:
        second = frame("2-0", event(PING, "evt_2"))
        api = MockApi(
            sse("retry: 0\n\n", frame("1-0", event(PING, "evt_1")), second[:-10]),
            # A block without an id doesn't lose the position.
            sse("retry: 0\n\n"),
            sse(second),
        )

        with connect(api).conversations.stream("cnv_1") as stream:
            received = [item.id for item in islice(stream, 2)]

        assert received == ["evt_1", "evt_2"]
        assert [sent.headers.get("Last-Event-ID") for sent in api.sent] == [None, "1-0", "1-0"]

    def test_raises_on_an_event_it_cannot_read(self, connect: Connect) -> None:
        api = MockApi(sse("data: not json\n\n", keep_open=True))

        with pytest.raises(SparkleError) as caught:
            list(connect(api).conversations.stream("cnv_1"))

        assert caught.value.code == "response.invalid_json"
        assert api.sent[0].closed

    def test_keeps_the_error_of_a_refusal_that_is_not_a_problem(self, connect: Connect) -> None:
        api = MockApi(raw(403, "<html>blocked</html>"))

        with pytest.raises(SparkleError, match="blocked"):
            list(connect(api).conversations.stream("cnv_1"))


def test_the_organizations_stream_resumes_resets_and_outlives_a_conversation(
    connect: Connect,
) -> None:
    api = MockApi(
        # The API opens with a position, to resume from when nothing has happened yet.
        sse("retry: 0\n\nid: 4-0\n\n"),
        # Too many streams are open. It waits for one to close.
        problem(429, "rate_limit.event_streams"),
        sse(
            frame("5-0", event("conversation.ended", "evt_5")),
            'event: stream.reset\ndata: {"type":"stream.reset"}\n\n',
            frame("6-0", event("moment.detected", "evt_6")),
            keep_open=True,
        ),
    )

    with connect(api).events.stream(last_event_id="3-0") as stream:
        ended, reset = islice(stream, 2)
        assert stream.last_event_id == "5-0", "a reset has no position of its own"
        moment = next(iter(stream))

    assert isinstance(reset, StreamResetEvent)
    assert (ended.id, moment.id, stream.last_event_id) == ("evt_5", "evt_6", "6-0")
    assert [sent.headers["Last-Event-ID"] for sent in api.sent] == ["3-0", "4-0", "4-0"]
    assert api.sent[2].closed
