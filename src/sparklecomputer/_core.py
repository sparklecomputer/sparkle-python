"""What both clients decide the same way: how a request is built, what its answer means, and whether
and when to try again. Nothing here does I/O.
"""

from __future__ import annotations

import json
import os
import random
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Any, TypeVar
from urllib.parse import quote

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError

from ._errors import SparkleError
from ._version import __version__
from .types import (
    EVENT_MODELS,
    STREAM_EVENT_MODELS,
    Event,
    FieldError,
    PageInfo,
    StreamEvent,
    UnknownEvent,
)

T = TypeVar("T")
ModelT = TypeVar("ModelT", bound=BaseModel)

DEFAULT_BASE_URL = "https://api.sparkle.ai/public/v1"

# A longer wait fails the call instead of holding it for minutes.
MAX_RETRY_AFTER = 60.0

# Every event stream holds a connection for as long as its call lasts, so there is no cap on them.
LIMITS = httpx.Limits(max_connections=None, max_keepalive_connections=20)

_FIELD_ERRORS = TypeAdapter(list[FieldError])


@dataclass(frozen=True)
class Config:
    api_key: str = field(repr=False)
    base_url: str
    timeout: float
    max_retries: int
    organization_id: str | None

    @classmethod
    def resolve(
        cls,
        api_key: str | None,
        base_url: str | None,
        timeout: float,
        max_retries: int,
        organization_id: str | None,
    ) -> Config:
        key = api_key or os.environ.get("SPARKLE_API_KEY")
        if not key:
            raise ValueError(
                "Missing API key: pass api_key or set the SPARKLE_API_KEY environment variable."
            )
        url = base_url or os.environ.get("SPARKLE_BASE_URL") or DEFAULT_BASE_URL
        return cls(key, url.rstrip("/"), timeout, max_retries, organization_id)

    def url(self, template: str, ids: Mapping[str, str | int]) -> str:
        return self.base_url + template.format_map({k: _segment(v) for k, v in ids.items()})

    def headers(self, accept: str) -> dict[str, str]:
        headers = {
            "X-API-Key": self.api_key,
            "Accept": accept,
            "User-Agent": f"sparklecomputer-python/{__version__}",
        }
        if self.organization_id:
            headers["X-Organization-ID"] = self.organization_id
        return headers

    def request_args(
        self,
        method: str,
        template: str,
        *,
        ids: Mapping[str, str | int],
        query: Mapping[str, Any] | None,
        body: Mapping[str, Any] | None,
        idempotency_key: str | None,
    ) -> dict[str, Any]:
        """The arguments of `httpx.Client.build_request`, the same for every attempt of a call."""
        headers = self.headers("application/json")
        content = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            content = json.dumps(
                body, default=_encode, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode()
        if method in ("POST", "PUT", "PATCH"):
            headers["Idempotency-Key"] = idempotency_key or str(uuid.uuid4())
        params = {k: _query_value(v) for k, v in (query or {}).items() if v is not None}
        return {
            "method": method,
            "url": self.url(template, ids),
            "params": params or None,
            "headers": headers,
            "content": content,
        }


def _segment(value: str | int) -> str:
    segment = quote(str(value), safe="")
    # These would address another resource: httpx resolves dot segments, and no id is the list.
    if segment in ("", ".", ".."):
        raise ValueError(f"Invalid id: {value!r}")
    return segment


def _encode(value: Any) -> str:
    if not isinstance(value, datetime):
        raise TypeError(f"{type(value).__name__} is not JSON serializable")
    if value.tzinfo is None:
        raise ValueError("The API needs a datetime with a timezone, such as datetime.now(UTC).")
    return value.isoformat()


def _query_value(value: Any) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    return _encode(value) if isinstance(value, datetime) else str(value)


def no_content(_: Any) -> None:
    """The decoder of an operation that answers without a body."""


def decode_page(item: type[ModelT], data: Any) -> tuple[list[ModelT], PageInfo]:
    items = [item.model_validate(value) for value in data["items"]]
    return items, PageInfo.model_validate(data["page_info"])


def decode_event(data: Any) -> Event:
    model = EVENT_MODELS.get(data["type"], UnknownEvent)
    return model.model_validate(data)


def decode_stream_event(data: Any) -> StreamEvent:
    model = STREAM_EVENT_MODELS.get(data["type"])
    return model.model_validate(data) if model else decode_event(data)


def decode(decoder: Callable[[Any], T], content: bytes | str, response: httpx.Response) -> T:
    """A successful body. One that can't be read is not retryable: the request already ran."""
    if decoder is no_content:
        return decoder(None)
    try:
        data = json.loads(content)
    except ValueError as caught:
        raise _unreadable(response, "invalid_json", "a body that isn't JSON") from caught
    try:
        return decoder(data)
    except (ValidationError, KeyError, TypeError) as caught:
        raise _unreadable(response, "invalid", "a body this SDK can't read") from caught


def _unreadable(response: httpx.Response, code: str, what: str) -> SparkleError:
    detail = f"The API answered {response.status_code} with {what}."
    return SparkleError(
        detail,
        title="Invalid response",
        status=response.status_code,
        detail=detail,
        code=f"response.{code}",
        request_id=response.headers.get("X-Request-ID"),
    )


def error_from_response(response: httpx.Response, content: bytes) -> SparkleError:
    try:
        problem = json.loads(content)
    except ValueError:
        problem = None
    # Without a problem document, as with a proxy's HTML page, the status speaks for the error.
    problem = problem if isinstance(problem, dict) else {}
    text = {key: value for key, value in problem.items() if isinstance(value, str)}
    try:
        errors = _FIELD_ERRORS.validate_python(problem.get("errors") or [])
    except ValidationError:
        errors = []
    status = response.status_code
    title = text.get("title") or response.reason_phrase or f"HTTP {status}"
    detail = text.get("detail", content.decode(errors="replace")[:200])
    retry_after = _parse_retry_after(response.headers.get("Retry-After"))
    if retry_after is None and isinstance(problem.get("retry_after"), int):
        retry_after = float(problem["retry_after"])
    return SparkleError(
        detail or title,
        type=text.get("type") or "about:blank",
        title=title,
        status=status,
        detail=detail,
        code=text.get("code") or f"http.{status}",
        request_id=text.get("request_id") or response.headers.get("X-Request-ID"),
        retry_after=retry_after,
        errors=errors,
    )


def network_error(caught: httpx.RequestError, timeout: float) -> SparkleError:
    timed_out = isinstance(caught, httpx.TimeoutException)
    detail = (
        f"The request timed out after {timeout:g} seconds."
        if timed_out
        else "The request got no response."
    )
    error = SparkleError(
        detail,
        title="Timeout" if timed_out else "Network error",
        detail=detail,
        code="network.timeout" if timed_out else "network.error",
    )
    error.__cause__ = caught
    return error


def _parse_retry_after(header: str | None) -> float | None:
    """Retry-After in seconds, from either form it takes: seconds or an HTTP date."""
    if header is None:
        return None
    if header.strip().isdecimal():
        return float(header)
    try:
        at = parsedate_to_datetime(header)
    except ValueError:
        return None
    return max(0.0, at.timestamp() - time.time())


def retry_delay(error: SparkleError | None, retry: int) -> float:
    """Retry-After when the API sent one, otherwise exponential backoff with jitter, up to 8 s."""
    if error is not None and error.retry_after is not None:
        return error.retry_after
    # The exponent is capped because a stream reconnects for as long as it takes.
    return min(8.0, 0.5 * 2.0 ** min(retry, 10)) * random.uniform(0.75, 1)


def next_attempt(
    error: SparkleError, retry: int, max_retries: int, *, retry_timeout: bool
) -> float:
    """Seconds to wait before trying again; raises the error when the call is over."""
    delay = retry_delay(error, retry)
    if (
        not error.is_retryable
        or (error.code == "network.timeout" and not retry_timeout)
        or retry >= max_retries
        or delay > MAX_RETRY_AFTER
    ):
        raise error
    return delay


def reconnect_delay(error: SparkleError | None, failures: int, retry: float | None) -> float:
    """Seconds before a stream reconnects.

    The server's `retry` applies to the first reconnect after a working connection. Failures after
    it back off, so a server that keeps failing isn't hammered.
    """
    if error is None and failures == 0 and retry is not None:
        return retry
    return retry_delay(error, failures)
