"""Checks that a webhook came from Sparkle. It needs no API key."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import Iterable
from typing import Protocol

from ._core import decode_event
from ._errors import SparkleSignatureError
from .types import Event

__all__ = ["WebhookHeaders", "verify"]


class WebhookHeaders(Protocol):
    """A request's headers: a dict, or what Django, Flask, FastAPI and others give you."""

    def items(self) -> Iterable[tuple[str, str]]: ...


def verify(
    payload: bytes | str, headers: WebhookHeaders, secret: str, *, tolerance: float = 300
) -> Event:
    """Checks a delivery's `Sparkle-Signature` and returns its event.

    Pass the body exactly as it arrived, before any JSON parsing: re-encoded JSON won't match.
    Raises SparkleSignatureError when the header is missing or malformed, no `v1` matches, or the
    timestamp is more than `tolerance` seconds from this clock.
    """
    # Text that isn't valid Unicode can't match, so it fails the check rather than this line.
    body = payload.encode(errors="replace") if isinstance(payload, str) else payload
    header = ",".join(v for k, v in headers.items() if k.lower() == "sparkle-signature")
    check_signature(body, header, secret, tolerance)
    return decode_event(json.loads(body))


def check_signature(body: bytes, header: str, secret: str, tolerance: float) -> None:
    if not secret:
        # Anyone can sign with an empty key.
        raise ValueError("The webhook secret is empty.")
    if not header:
        raise SparkleSignatureError("The Sparkle-Signature header is missing.")
    timestamp = ""
    signatures: list[bytes] = []
    for part in header.split(","):
        key, _, value = part.partition("=")
        if key.strip() == "t":
            timestamp = value.strip()
        elif key.strip() == "v1":
            signatures.append(value.strip().lower().encode(errors="replace"))
    if not (timestamp.isascii() and timestamp.isdecimal()):
        raise SparkleSignatureError("The Sparkle-Signature header has no valid timestamp.")
    if not signatures:
        raise SparkleSignatureError("The Sparkle-Signature header has no v1 signature.")
    # float, not int: it takes any number of digits.
    if abs(time.time() - float(timestamp)) > tolerance:
        raise SparkleSignatureError(
            f"The signature's timestamp is outside the {tolerance:g}s tolerance."
        )
    signed = timestamp.encode() + b"." + body
    expected = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest().encode()
    if not any(hmac.compare_digest(expected, signature) for signature in signatures):
        raise SparkleSignatureError("No v1 signature matches the payload.")
