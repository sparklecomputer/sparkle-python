"""The I/O the two clients do differently, which scripts/generate.py can't derive.

Redirects are never followed, even by a caller's http_client: httpx would send the API key along.
"""

from __future__ import annotations

import time

import anyio
import httpx


def send(
    client: httpx.Client, request: httpx.Request, timeout: float
) -> tuple[httpx.Response, bytes]:
    """One attempt: the response and its whole body.

    httpx applies `timeout` to connecting, to sending and to each read. The deadline also ends a
    body that keeps trickling in, but only between two reads.
    """
    deadline = time.monotonic() + timeout
    response = client.send(request, stream=True, follow_redirects=False)
    try:
        chunks = []
        for chunk in response.iter_bytes():
            if time.monotonic() > deadline:
                raise httpx.ReadTimeout("The response took too long.", request=request)
            chunks.append(chunk)
    finally:
        response.close()
    return response, b"".join(chunks)


async def async_send(
    client: httpx.AsyncClient, request: httpx.Request, timeout: float
) -> tuple[httpx.Response, bytes]:
    """One attempt, over within `timeout`: the response and its whole body."""
    try:
        with anyio.fail_after(timeout):
            response = await client.send(request, follow_redirects=False)
    except TimeoutError as caught:
        raise httpx.ReadTimeout("The response took too long.", request=request) from caught
    return response, response.content


def sleep(seconds: float) -> None:
    time.sleep(seconds)


async def async_sleep(seconds: float) -> None:
    await anyio.sleep(seconds)
