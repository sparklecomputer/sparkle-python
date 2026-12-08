from __future__ import annotations

import httpx
from typing_extensions import Self

from .._core import Config
from ._http import AsyncHttpClient
from ._resources import (
    AsyncConnections,
    AsyncConversations,
    AsyncDestinations,
    AsyncEvents,
    AsyncMe,
    AsyncMoments,
    AsyncOrganizations,
    AsyncPlan,
    AsyncWebhooks,
)


class AsyncSparkle:
    """The Sparkle API client.

    ```python
    sparkle = AsyncSparkle()  # reads SPARKLE_API_KEY
    created = await sparkle.conversations.create(title="Weekly sync")
    ```

    Share one instance: it keeps its connections open between calls. Close it with `aclose()`, or
    use it in an `async with` block.
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        organization_id: str | None = None,
        base_url: str | None = None,
        timeout: float = 60.0,
        max_retries: int = 2,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        """
        Args:
            api_key: An API key, `spk_test_…` or `spk_live_…`, or a personal access token, `pat_…`;
                the SPARKLE_API_KEY variable when absent.
            organization_id: Only a personal access token needs it, when you have several
                organizations; `organizations.list()` finds the ID.
            base_url: The API's URL, `/public/v1` included; the SPARKLE_BASE_URL variable when
                absent, then `https://api.sparkle.ai/public/v1`.
            timeout: Seconds one attempt may take, response body included. A call's own `timeout`,
                and evaluate's 100-second default, take precedence.
            max_retries: Retries of a call whose SparkleError `is_retryable`. Streams don't use it,
                and evaluate never retries a timeout.
            http_client: Sends the requests, for a proxy or custom certificates. You close it.
        """
        self._http = AsyncHttpClient(
            Config.resolve(api_key, base_url, timeout, max_retries, organization_id), http_client
        )
        self.connections = AsyncConnections(self._http)
        self.conversations = AsyncConversations(self._http)
        self.destinations = AsyncDestinations(self._http)
        self.events = AsyncEvents(self._http)
        self.me = AsyncMe(self._http)
        self.moments = AsyncMoments(self._http)
        self.organizations = AsyncOrganizations(self._http)
        self.plan = AsyncPlan(self._http)
        self.webhooks = AsyncWebhooks(self._http)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
