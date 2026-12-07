from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Mapping
from typing import Any, Generic, TypeVar

import httpx
from typing_extensions import Self

from .. import _core
from .._errors import SparkleError
from .._io import async_sleep
from .._sse import ServerSentEventParser
from ..types import StreamEvent
from ._http import AsyncHttpClient

EventT = TypeVar("EventT", bound=StreamEvent)


class AsyncStream(Generic[EventT]):
    """Events as they happen.

    It reconnects after a dropped or idle connection, a network failure, a 408, a 429 or a 5xx,
    resuming after `last_event_id`, and raises a SparkleError on any other failure.

    After leaving the loop early, close the connection with `aclose()`, or use `async with`.
    """

    def __init__(
        self,
        http: AsyncHttpClient,
        template: str,
        decoder: Callable[[Any], EventT],
        *,
        ids: Mapping[str, str] | None = None,
        last_event_id: str | None,
        idle_timeout: float | None,
        close_on_end: bool,
    ) -> None:
        self.last_event_id = last_event_id
        """The position after the last event received, to resume from in a later stream. It is the
        stream's own id, not the event's `id`.
        """
        self._http = http
        self._template = template
        self._decoder = decoder
        self._ids = ids or {}
        self._idle_timeout = idle_timeout or None
        self._close_on_end = close_on_end
        self._events = self._follow()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> EventT:
        return await self._events.__anext__()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._events.aclose()

    async def _follow(self) -> AsyncGenerator[EventT, None]:
        failures = 0
        retry: float | None = None
        while True:
            error: SparkleError | None = None
            try:
                response = await self._http.open_stream(
                    self._template,
                    ids=self._ids,
                    last_event_id=self.last_event_id,
                    idle_timeout=self._idle_timeout,
                )
            except SparkleError as caught:
                if not caught.is_retryable:
                    raise
                error = caught
            else:
                parser = ServerSentEventParser()
                try:
                    async for chunk in response.aiter_bytes():
                        for frame in parser.feed(chunk):
                            if frame.retry is not None:
                                retry = frame.retry / 1000
                            if frame.id is not None:
                                self.last_event_id = frame.id
                            if frame.data is None:
                                continue
                            failures = 0
                            event = _core.decode(self._decoder, frame.data, response)
                            yield event
                            if self._close_on_end and event.type == "conversation.ended":
                                return
                except httpx.RequestError:
                    # The connection dropped or went idle: reconnect below.
                    pass
                finally:
                    await response.aclose()
            await async_sleep(_core.reconnect_delay(error, failures, retry))
            failures += 1
