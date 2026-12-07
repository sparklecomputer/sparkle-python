from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Iterator
from typing import Generic, TypeVar

from .types import PageInfo

T = TypeVar("T")


class _BasePage(Generic[T]):
    def __init__(self, items: list[T], page_info: PageInfo) -> None:
        self.items = items
        """This page's items."""
        self.page_info = page_info

    def has_next_page(self) -> bool:
        return self.page_info.has_next_page and self.page_info.end_cursor is not None

    def _next_cursor(self) -> str:
        if not self.page_info.has_next_page or self.page_info.end_cursor is None:
            raise ValueError("This is the last page: check has_next_page() first.")
        return self.page_info.end_cursor


class Page(_BasePage[T]):
    """One page of a listing. Iterating it yields its items, then every later page's."""

    def __init__(
        self, items: list[T], page_info: PageInfo, load: Callable[[str | None], Page[T]]
    ) -> None:
        super().__init__(items, page_info)
        self._load = load

    def next_page(self) -> Page[T]:
        """The page after this one; check has_next_page first."""
        return self._load(self._next_cursor())

    def __iter__(self) -> Iterator[T]:
        page = self
        yield from page.items
        while page.has_next_page():
            page = page.next_page()
            yield from page.items


class AsyncPage(_BasePage[T]):
    """One page of a listing. Iterating it yields its items, then every later page's."""

    def __init__(
        self,
        items: list[T],
        page_info: PageInfo,
        load: Callable[[str | None], Awaitable[AsyncPage[T]]],
    ) -> None:
        super().__init__(items, page_info)
        self._load = load

    async def next_page(self) -> AsyncPage[T]:
        """The page after this one; check has_next_page first."""
        return await self._load(self._next_cursor())

    async def __aiter__(self) -> AsyncIterator[T]:
        page = self
        for item in page.items:
            yield item
        while page.has_next_page():
            page = await page.next_page()
            for item in page.items:
                yield item


class AsyncPager(Generic[T]):
    """A listing call. Await it for the first page, or iterate it with `async for` for every item
    of every page, each page fetched as the loop reaches it.
    """

    def __init__(self, first: Callable[[], Awaitable[AsyncPage[T]]]) -> None:
        self._first = first

    def __await__(self) -> Generator[None, None, AsyncPage[T]]:
        return self._first().__await__()

    async def __aiter__(self) -> AsyncIterator[T]:
        async for item in await self:
            yield item


def paginate(load: Callable[[str | None], Page[T]], cursor: str | None) -> Page[T]:
    return load(cursor)


def async_paginate(
    load: Callable[[str | None], Awaitable[AsyncPage[T]]], cursor: str | None
) -> AsyncPager[T]:
    return AsyncPager(lambda: load(cursor))
