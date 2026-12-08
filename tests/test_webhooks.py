from __future__ import annotations

import hashlib
import hmac
import json
import math
import time

import pytest
from mock_api import event

from sparklecomputer import SparkleSignatureError, webhooks
from sparklecomputer.types import Moment, MomentDetectedEvent, UnknownEvent

SECRET = "whsec_test_secret"
BODY = json.dumps(event("moment.detected"))


def sign(t: int, body: str = BODY, secret: str = SECRET) -> str:
    return hmac.new(secret.encode(), f"{t}.{body}".encode(), hashlib.sha256).hexdigest()


def now() -> int:
    return int(time.time())


@pytest.mark.parametrize("name", ["Sparkle-Signature", "sparkle-signature"])
@pytest.mark.parametrize("body", [BODY, BODY.encode()])
def test_returns_the_event_when_the_signature_matches(name: str, body: str | bytes) -> None:
    headers = {"Host": "example.com", name: f"t={now()},v1={sign(now())}"}

    received = webhooks.verify(body, headers, SECRET)

    assert isinstance(received, MomentDetectedEvent)
    assert isinstance(received.data, Moment)
    assert (received.id, received.data.conversation_id) == ("evt_1", "text")


def test_returns_an_event_of_a_type_newer_than_the_sdk() -> None:
    body = json.dumps(event("call.transferred", data={"to": "sales"}))

    received = webhooks.verify(
        body, {"Sparkle-Signature": f"t={now()},v1={sign(now(), body)}"}, SECRET
    )

    assert isinstance(received, UnknownEvent)
    assert (received.type, received.data) == ("call.transferred", {"to": "sales"})


def test_reads_a_replayed_moment_stored_before_its_conversation_had_a_url() -> None:
    stored = event("moment.detected")
    del stored["data"]["conversation"]["url"]
    body = json.dumps(stored)

    received = webhooks.verify(
        body, {"Sparkle-Signature": f"t={now()},v1={sign(now(), body)}"}, SECRET
    )

    assert isinstance(received, MomentDetectedEvent)
    assert received.data.conversation
    assert (received.data.conversation.title, received.data.conversation.url) == ("text", None)


def test_rejects_a_tampered_body() -> None:
    headers = {"Sparkle-Signature": f"t={now()},v1={sign(now())}"}

    with pytest.raises(SparkleSignatureError):
        webhooks.verify(BODY.replace("evt_1", "evt_2"), headers, SECRET)


@pytest.mark.parametrize("shift", [-302, 302])
def test_rejects_a_timestamp_outside_the_tolerance_and_takes_a_custom_one(shift: int) -> None:
    t = now() + shift
    headers = {"Sparkle-Signature": f"t={t},v1={sign(t)}"}

    with pytest.raises(SparkleSignatureError, match="tolerance"):
        webhooks.verify(BODY, headers, SECRET)
    assert webhooks.verify(BODY, headers, SECRET, tolerance=600).id == "evt_1"


def test_accepts_any_matching_v1_among_several() -> None:
    t = now()
    header = f"t={t}, v1={sign(t, secret='old')}, v1=nothex, v1={sign(t)}"

    assert webhooks.verify(BODY, {"Sparkle-Signature": header}, SECRET).id == "evt_1"


def test_matches_the_signature_the_api_sends_while_a_rotation_overlaps() -> None:
    # The header the API sends for this body during an overlap of whsec_new over whsec_old. Its own
    # tests pin the same value.
    body = b'{"type":"webhook.ping"}'
    header = (
        "t=1764763200,"
        "v1=db7c62a9ca4b2490f760d3833fe8ac2fee7b9cf5963b0aed82427f3ca535ee1e,"
        "v1=192556f48f608757635d34653f5b63dd953e410ef962ea09e3a239a2f9144c6b"
    )

    for secret in ("whsec_old", "whsec_new"):
        webhooks.check_signature(body, header, secret, math.inf)
    with pytest.raises(SparkleSignatureError):
        webhooks.check_signature(body, header, "whsec_other", math.inf)


@pytest.mark.parametrize(
    "header",
    [
        "",
        "nonsense",
        "v1=abcd",
        f"t={now()}",
        f"t=soon,v1={sign(now())}",
        f"t=-{now()},v1={sign(now())}",
        "t=²,v1=abcd",
        f"t={'9' * 5000},v1=abcd",
        f"t={now()},v1=é",
        f"t={now()},v1=\udce9",
    ],
)
def test_rejects_a_missing_or_malformed_header(header: str) -> None:
    for headers in ({"Sparkle-Signature": header}, {}):
        with pytest.raises(SparkleSignatureError):
            webhooks.verify(BODY, headers, SECRET)


def test_refuses_an_empty_secret_which_anyone_can_sign_with() -> None:
    headers = {"Sparkle-Signature": f"t={now()},v1={sign(now(), secret='')}"}

    with pytest.raises(ValueError, match="empty"):
        webhooks.verify(BODY, headers, "")
