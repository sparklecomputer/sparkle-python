from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel

from .. import _core
from .._io import async_send, async_sleep
from .._pages import AsyncPage, AsyncPager, async_paginate

T = TypeVar("T")
ModelT = TypeVar("ModelT", bound=BaseModel)


class AsyncHttpClient:
    """Sends the resources' requests: timeouts, retries and pages."""

    def __init__(self, config: _core.Config, client: httpx.AsyncClient | None) -> None:
        self.config = config
        self._owned = client is None
        self._client = client or httpx.AsyncClient(limits=_core.LIMITS)

    async def aclose(self) -> None:
        if self._owned:
            await self._client.aclose()

    async def request(
        self,
        method: str,
        template: str,
        decoder: Callable[[Any], T],
        *,
        ids: Mapping[str, str | int] | None = None,
        query: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        retry_timeout: bool = True,
    ) -> T:
        """`retry_timeout` is False for a call whose timed-out attempt may still be running, which a
        retry would conflict with.
        """
        args = self.config.request_args(
            method,
            template,
            ids=ids or {},
            query=query,
            body=body,
            idempotency_key=idempotency_key,
        )
        limit = self.config.timeout if timeout is None else timeout
        retry = 0
        while True:
            request = self._client.build_request(**args, timeout=limit)
            try:
                response, content = await async_send(self._client, request, limit)
            except httpx.RequestError as caught:
                error = _core.network_error(caught, limit)
            else:
                if response.is_success:
                    return _core.decode(decoder, content, response)
                error = _core.error_from_response(response, content)
            delay = _core.next_attempt(
                error, retry, self.config.max_retries, retry_timeout=retry_timeout
            )
            await async_sleep(delay)
            retry += 1

    def list(
        self,
        template: str,
        item: type[ModelT],
        *,
        ids: Mapping[str, str | int] | None = None,
        query: Mapping[str, Any] | None = None,
        limit: int | None,
        cursor: str | None,
        timeout: float | None,
    ) -> AsyncPager[ModelT]:
        """A listing's pages, every one fetched with the same `query` and `limit`."""

        async def load(cursor: str | None) -> AsyncPage[ModelT]:
            items, page_info = await self.request(
                "GET",
                template,
                lambda data: _core.decode_page(item, data),
                ids=ids,
                query={**(query or {}), "limit": limit, "cursor": cursor},
                timeout=timeout,
            )
            return AsyncPage(items, page_info, load)

        return async_paginate(load, cursor)

    async def open_stream(
        self,
        template: str,
        *,
        ids: Mapping[str, str],
        last_event_id: str | None,
        idle_timeout: float | None,
    ) -> httpx.Response:
        """Opens an event stream, whose body fails with a ReadTimeout after `idle_timeout` seconds
        without a byte. The caller closes it.
        """
        headers = self.config.headers("text/event-stream")
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        request = self._client.build_request(
            "GET",
            self.config.url(template, ids),
            headers=headers,
            timeout=self.config.timeout,
        )
        try:
            response = await self._client.send(request, stream=True, follow_redirects=False)
            if response.is_success:
                # The client's timeout bounds the wait for the headers, this one the body's reads:
                # httpcore looks it up again when it starts on the body.
                request.extensions["timeout"]["read"] = idle_timeout
                return response
            try:
                content = await response.aread()
            finally:
                await response.aclose()
        except httpx.RequestError as caught:
            raise _core.network_error(caught, self.config.timeout) from caught
        raise _core.error_from_response(response, content)
