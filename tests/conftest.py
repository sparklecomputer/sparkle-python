from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import pytest
from mock_api import MockApi

from sparklecomputer import AsyncPager, AsyncSparkle, Sparkle

Connect = Callable[..., Any]


async def first_page(pager: AsyncPager[Any]) -> Any:
    return await pager


class Blocking:
    """An async object used as its sync counterpart, so that one test covers both clients."""

    def __init__(self, target: Any, loop: asyncio.AbstractEventLoop) -> None:
        self._target = target
        self._loop = loop

    def _wrap(self, value: Any) -> Any:
        if inspect.iscoroutine(value):
            return self._wrap(self._loop.run_until_complete(value))
        if isinstance(value, AsyncPager):
            return self._wrap(first_page(value))
        if inspect.ismethod(value):
            return lambda *args, **kwargs: self._wrap(value(*args, **kwargs))
        return Blocking(value, self._loop) if type(value).__name__.startswith("Async") else value

    def __getattr__(self, name: str) -> Any:
        return self._wrap(getattr(self._target, {"close": "aclose"}.get(name, name)))

    def __iter__(self) -> Iterator[Any]:
        iterator = self._target.__aiter__()
        while True:
            try:
                yield self._loop.run_until_complete(iterator.__anext__())
            except StopAsyncIteration:
                return

    def __enter__(self) -> Any:
        return self._wrap(self._target.__aenter__())

    def __exit__(self, *exc: object) -> None:
        self._wrap(self._target.__aexit__(*exc))


@pytest.fixture(params=["sync", "async"])
def connect(request: pytest.FixtureRequest) -> Iterator[Connect]:
    """Makes a client of either kind that talks to a MockApi."""
    if request.param == "sync":
        yield lambda api, **options: Sparkle(
            **{
                "api_key": "spk_test_key",
                "http_client": httpx.Client(transport=api, follow_redirects=True),
                **options,
            }
        )
        return

    loop = asyncio.new_event_loop()

    def connect_async(api: MockApi, **options: Any) -> Blocking:
        client = httpx.AsyncClient(transport=api, follow_redirects=True)
        options = {"api_key": "spk_test_key", "http_client": client, **options}
        return Blocking(AsyncSparkle(**options), loop)

    yield connect_async
    loop.run_until_complete(loop.shutdown_asyncgens())
    loop.close()


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retries at once, and hides the developer's own settings."""
    monkeypatch.delenv("SPARKLE_API_KEY", raising=False)
    monkeypatch.delenv("SPARKLE_BASE_URL", raising=False)
    monkeypatch.setattr("sparklecomputer._core.random.uniform", lambda *_: 0.0)
