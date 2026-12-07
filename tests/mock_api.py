"""A Sparkle API that knows only the OpenAPI spec. It fails the test on any request the spec doesn't
allow, and builds its answers from the spec's schemas.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.parse import unquote

import anyio
import httpx
from generate import ALWAYS_SET, REF_PREFIX, load_spec, operations, stream_events
from jsonschema import Draft202012Validator

SPEC = load_spec()
SCHEMAS: dict[str, Any] = SPEC["components"]["schemas"]
BASE_PATH = "/public/v1"


def check(value: Any, schema: dict[str, Any]) -> None:
    Draft202012Validator({**schema, "components": SPEC["components"]}).validate(value)


def example(schema: dict[str, Any], *, full: bool, name: str = "") -> Any:
    """A value the schema allows: every field set, or only those the server always sends."""
    if ref := schema.get("$ref"):
        name = ref.removeprefix(REF_PREFIX)
        return example(SCHEMAS[name], full=full, name=name)
    if options := schema.get("anyOf"):
        return example(options[0 if full else -1], full=full)
    kinds = schema.get("type", "string")
    if isinstance(kinds, list):
        if not full:
            return None
        kinds = kinds[0]
    if kinds == "object":
        if isinstance(values := schema.get("additionalProperties"), dict):
            return {"key": example(values, full=full)} if full else {}
        return {
            field: example(definition, full=full or (name, field) in ALWAYS_SET)
            for field, definition in schema.get("properties", {}).items()
            if full or field in schema.get("required", []) or (name, field) in ALWAYS_SET
        }
    if kinds == "array":
        return [example(schema["items"], full=full)] if full else []
    if "enum" in schema:
        return schema["enum"][0]
    if schema.get("format") == "date-time":
        return "2026-12-03T15:00:00Z"
    return {"string": "text", "integer": 7, "number": 0.5, "boolean": True, "null": None}[kinds]


@dataclass
class Operation:
    id: str
    method: str
    path: str
    definition: dict[str, Any]

    @property
    def query(self) -> dict[str, dict[str, Any]]:
        return {
            parameter["name"]: parameter["schema"]
            for parameter in self.definition.get("parameters", [])
            if parameter["in"] == "query"
        }

    @property
    def body(self) -> dict[str, Any] | None:
        request = self.definition.get("requestBody")
        return request["content"]["application/json"]["schema"] if request else None

    @property
    def success(self) -> tuple[int, dict[str, Any] | None]:
        """The status of a successful answer, and its JSON schema when it has a body."""
        status, response = next(iter(self.definition["responses"].items()))
        content = response.get("content", {}).get("application/json")
        return int(status), content and content["schema"]

    @property
    def events(self) -> dict[str, dict[str, Any]]:
        """The events it streams, each type with its schema."""
        return stream_events(self.definition)

    def matches(self, method: str, path: str) -> bool:
        pattern = re.sub(r"\\{\w+\\}", "[^/]+", re.escape(self.path))
        return method == self.method and re.fullmatch(pattern, path) is not None


# A literal segment wins over a parameter, so /moments/templates isn't a moment's id.
OPERATIONS = sorted(
    (Operation(op["operationId"], method, path, op) for method, path, op in operations(SPEC)),
    key=lambda operation: operation.path.count("{"),
)


@dataclass
class Sent:
    """A request the mock received and found valid."""

    operation: Operation
    path: str
    query: dict[str, str]
    headers: httpx.Headers
    body: Any
    closed: bool = False
    """Whether its event stream's connection was closed."""

    @property
    def key(self) -> str:
        return str(self.headers["Idempotency-Key"])


def validate(request: httpx.Request) -> Sent:
    path = request.url.raw_path.decode().partition("?")[0].removeprefix(BASE_PATH)
    operation = next((op for op in OPERATIONS if op.matches(request.method, path)), None)
    assert operation, f"The spec has no {request.method} {path}"
    assert request.headers["X-API-Key"].startswith("spk_")

    for parameter in operation.definition.get("parameters", []):
        if parameter["in"] == "header" and parameter.get("required"):
            assert request.headers.get(parameter["name"]), f"No {parameter['name']} header"
    needs_key = any(
        parameter["name"] == "Idempotency-Key"
        for parameter in operation.definition.get("parameters", [])
    )
    assert ("Idempotency-Key" in request.headers) == needs_key

    query = dict(request.url.params)
    for name, value in query.items():
        assert name in operation.query, f"{operation.id} has no {name} parameter"
        schema = operation.query[name]
        check(json.loads(value) if schema["type"] in ("integer", "boolean") else value, schema)
        if schema.get("format") == "date-time":
            assert datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo

    content = request.read()
    body = json.loads(content) if content else None
    if operation.body:
        assert request.headers["Content-Type"] == "application/json"
        check(body, operation.body)
    else:
        assert not content, f"{operation.id} takes no body"
    return Sent(operation, unquote(path), query, request.headers, body)


Answer = Callable[[httpx.Request, Sent], httpx.Response]


def ok(*, full: bool = True, **fields: Any) -> Answer:
    """The operation's successful answer, with `fields` set on it."""

    def answer(_: httpx.Request, sent: Sent) -> httpx.Response:
        status, schema = sent.operation.success
        if schema is None:
            return httpx.Response(status)
        body = example(schema, full=full)
        if fields:
            body = {**body, **fields}
        check(body, schema)
        return httpx.Response(status, json=body)

    return answer


def page(items: list[dict[str, Any]], end_cursor: str | None) -> Answer:
    """A listing's page, each item the schema's example with those fields set."""

    def answer(request: httpx.Request, sent: Sent) -> httpx.Response:
        _, schema = sent.operation.success
        assert schema
        item = example(schema, full=True)["items"][0]
        page_info = {
            "start_cursor": None,
            "end_cursor": end_cursor,
            "has_next_page": end_cursor is not None,
            "has_previous_page": False,
        }
        return ok(items=[{**item, **fields} for fields in items], page_info=page_info)(
            request, sent
        )

    return answer


def problem(status: int, code: str, *, retry_after: str | None = None, **fields: Any) -> Answer:
    body = {
        **example({"$ref": f"{REF_PREFIX}ErrorResponse"}, full=False),
        "status": status,
        "code": code,
        **fields,
    }
    check(body, {"$ref": f"{REF_PREFIX}ErrorResponse"})
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return lambda *_: httpx.Response(status, json=body, headers=headers)


def raw(status: int, text: str, headers: dict[str, str] | None = None) -> Answer:
    return lambda *_: httpx.Response(status, text=text, headers=headers)


def event(type: str, id: str = "evt_1", **fields: Any) -> dict[str, Any]:
    """An event as the spec's webhooks define it; one of an unknown type looks like a ping."""
    known = SPEC["webhooks"].get(type) or SPEC["webhooks"]["webhook.ping"]
    schema = known["post"]["requestBody"]["content"]["application/json"]["schema"]
    return {**example(schema, full=True), "id": id, "type": type, **fields}


def frame(position: str, event: dict[str, Any]) -> str:
    return f"id: {position}\nevent: {event['type']}\ndata: {json.dumps(event)}\n\n"


class EventStream(httpx.SyncByteStream, httpx.AsyncByteStream):
    """Sends `chunks`, then ends, or with `keep_open` stays silent until the read times out, as a
    live stream's connection does.
    """

    def __init__(
        self, chunks: Iterable[str], keep_open: bool, request: httpx.Request, sent: Sent
    ) -> None:
        self._chunks = chunks
        self._keep_open = keep_open
        self._request = request
        self._sent = sent

    def __iter__(self) -> Iterator[bytes]:
        for chunk in self._chunks:
            yield chunk.encode()
        if self._keep_open:
            time.sleep(self._read_timeout())
            raise httpx.ReadTimeout("idle", request=self._request)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk.encode()
        if self._keep_open:
            await anyio.sleep(self._read_timeout())
            raise httpx.ReadTimeout("idle", request=self._request)

    def _read_timeout(self) -> float:
        timeout: float | None = self._request.extensions["timeout"]["read"]
        assert timeout is not None and timeout < 1, "The test would wait for a silent stream"
        return timeout

    def close(self) -> None:
        self._sent.closed = True

    async def aclose(self) -> None:
        self._sent.closed = True


def sse(*chunks: str, keep_open: bool = False) -> Answer:
    return lambda request, sent: httpx.Response(
        200,
        headers={"Content-Type": "text/event-stream"},
        stream=EventStream(chunks, keep_open, request, sent),
    )


@dataclass
class Slow:
    """Answers after `seconds`, unless the attempt times out first."""

    seconds: float
    answer: Answer


class MockApi(httpx.BaseTransport, httpx.AsyncBaseTransport):
    """Validates each request, records it and gives it the next answer."""

    def __init__(self, *answers: Answer | Slow | Exception) -> None:
        self.answers = list(answers)
        self.sent: list[Sent] = []

    def _next(self, request: httpx.Request) -> tuple[Sent, float, Answer]:
        sent = validate(request)
        self.sent.append(sent)
        assert self.answers, f"Unexpected request: {sent.operation.id}"
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, Slow):
            return sent, answer.seconds, answer.answer
        return sent, 0, answer

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        sent, seconds, answer = self._next(request)
        timeout = request.extensions["timeout"]["read"]
        if seconds > timeout:
            time.sleep(timeout)
            raise httpx.ReadTimeout("slow", request=request)
        time.sleep(seconds)
        return answer(request, sent)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        # No timeout of its own: the client has to enforce it.
        sent, seconds, answer = self._next(request)
        await anyio.sleep(seconds)
        return answer(request, sent)
