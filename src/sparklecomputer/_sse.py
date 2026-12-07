from __future__ import annotations

import codecs
import re
from collections.abc import Iterator
from typing import NamedTuple

# Not str.splitlines, which also splits on characters that may appear inside the JSON.
_LINE_END = re.compile(r"\r\n|\r|\n")


class ServerSentEvent(NamedTuple):
    """One block of a stream; `data` is None on a block that only sets fields."""

    id: str | None
    """The stream's last event id, which persists from one block to the next."""
    event: str
    data: str | None
    retry: int | None


class ServerSentEventParser:
    """Parses a server-sent event body as the HTML standard does.

    Takes CRLF, CR and LF line ends, chunks split anywhere, multi-line data, comments and `retry`.
    An event cut off by the end of the body is dropped.
    """

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8-sig")(errors="replace")
        self._partial_line = ""
        self._after_cr = False
        self._id: str | None = None
        self._start_block()

    def _start_block(self) -> None:
        self._event = ""
        self._data: list[str] = []
        self._retry: int | None = None
        self._has_fields = False

    def feed(self, chunk: bytes) -> Iterator[ServerSentEvent]:
        text = self._decoder.decode(chunk)
        if not text:
            return
        # A CR that ended the last chunk already ended its line: this LF is the rest of a CRLF.
        if self._after_cr and text[0] == "\n":
            text = text[1:]
        self._after_cr = text.endswith("\r")
        *lines, self._partial_line = _LINE_END.split(self._partial_line + text)
        for line in lines:
            if line:
                self._field(line)
                continue
            if self._has_fields:
                data = "\n".join(self._data) if self._data else None
                yield ServerSentEvent(self._id, self._event or "message", data, self._retry)
            self._start_block()

    def _field(self, line: str) -> None:
        name, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if name == "event":
            self._event = value
        elif name == "data":
            self._data.append(value)
        elif name == "id":
            if "\0" not in value:
                self._id = value
        elif name == "retry":
            if value.isascii() and value.isdecimal():
                self._retry = int(value)
        else:
            # An unknown field, or a comment, whose name is empty.
            return
        self._has_fields = True
