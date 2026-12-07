"""Sparkle's Python SDK: send a live transcript, get a typed event the moment something happens."""

from . import types, webhooks
from ._async._client import AsyncSparkle
from ._async._stream import AsyncStream
from ._errors import SparkleError, SparkleSignatureError
from ._pages import AsyncPage, AsyncPager, Page
from ._sync._client import Sparkle
from ._sync._stream import Stream
from ._version import __version__

__all__ = [
    "AsyncPage",
    "AsyncPager",
    "AsyncSparkle",
    "AsyncStream",
    "Page",
    "Sparkle",
    "SparkleError",
    "SparkleSignatureError",
    "Stream",
    "__version__",
    "types",
    "webhooks",
]
