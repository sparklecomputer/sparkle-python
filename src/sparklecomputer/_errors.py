from __future__ import annotations

from .types import FieldError


class SparkleError(Exception):
    """Every failed API call raises this.

    It carries the API's RFC 9457 problem, or one built for a request that got no response
    (`status` 0, `code` `network.error` or `network.timeout`).
    """

    # Every argument but the message has a default so that the exception can be pickled.
    def __init__(
        self,
        message: str,
        *,
        type: str = "about:blank",
        title: str = "",
        status: int = 0,
        detail: str = "",
        code: str = "",
        request_id: str | None = None,
        retry_after: float | None = None,
        errors: list[FieldError] | None = None,
    ) -> None:
        super().__init__(message)
        self.type = type
        """URI of the error type."""
        self.title = title
        self.status = status
        """HTTP status; 0 when no response arrived."""
        self.detail = detail
        self.code = code
        """Machine-readable code, such as `validation.required`."""
        self.request_id = request_id
        """Quote it to support; None when no response arrived."""
        self.retry_after = retry_after
        """Seconds the API asked to wait before retrying, from a 429's Retry-After."""
        self.errors = errors or []
        """Per-field problems on a validation error."""

    @property
    def is_retryable(self) -> bool:
        """Whether sending the same request again can succeed.

        True with no response at all, a 408, a 429, a 5xx other than `audio.not_configured` (the
        deployment transcribes no audio, which a retry won't change), or a 409 because the first
        request with this Idempotency-Key is still running.
        """
        return (
            self.status in (0, 408, 429)
            or (self.status >= 500 and self.code != "audio.not_configured")
            or (self.status == 409 and self.code == "conflict.idempotency_key")
        )


class SparkleSignatureError(Exception):
    """A webhook delivery whose `Sparkle-Signature` is missing, malformed, wrong or too old."""
