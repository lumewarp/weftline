"""Terminal input and output for cli_chat.py. Nothing here knows about Weftline."""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import json
import os
import sys
import unicodedata
from typing import TextIO


def safe_text(text: str, keep_newlines: bool = True) -> str:
    """Render terminal control characters harmlessly."""
    out: list[str] = []
    for ch in text:
        code = ord(ch)
        if ch == "\n":
            out.append("\n" if keep_newlines else "\\n")
        elif ch == "\t":
            out.append("    " if keep_newlines else "\\t")
        elif code < 0x20 or 0x7F <= code <= 0x9F:
            out.append(f"\\x{code:02x}")
        elif unicodedata.category(ch) in ("Cf", "Zl", "Zp") and ch != "\u200d":
            # U+200D only joins emoji.
            out.append(f"\\u{code:04x}")
        else:
            out.append(ch)
    return "".join(out)


def one_line(value: object) -> str:
    return safe_text(str(value), keep_newlines=False)


def json_line(value: object) -> str:
    try:
        return one_line(json.dumps(value, ensure_ascii=False, sort_keys=True))
    except (TypeError, ValueError):
        return one_line(repr(value))


class LineReader:
    """Read lines from a terminal or pipe without blocking the event loop."""

    def __init__(
        self, loop: asyncio.AbstractEventLoop, stream: TextIO = sys.stdin
    ) -> None:
        self.loop, self.stream = loop, stream
        self.fd = stream.fileno()
        self.lines: asyncio.Queue[str | None] = asyncio.Queue()
        self.buf = ""
        self.decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self.closed = False
        loop.add_reader(self.fd, self._readable)

    def _readable(self) -> None:
        try:
            chunk = os.read(self.fd, 4096)
        except OSError:
            chunk = b""
        if not chunk:
            self.close()
            return
        self.buf += self.decoder.decode(chunk)
        while "\n" in self.buf:
            line, self.buf = self.buf.split("\n", 1)
            self.lines.put_nowait(line)

    async def readline(self) -> str | None:
        return await self.lines.get()

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        with contextlib.suppress(Exception):
            self.loop.remove_reader(self.fd)
        if self.buf:
            self.lines.put_nowait(self.buf)
            self.buf = ""
        self.lines.put_nowait(None)


class Screen:
    """Write text and remember whether the cursor is at the start of a line."""

    def __init__(self, out: TextIO = sys.stdout) -> None:
        self.out = out
        self.at_line_start = True

    def write(self, text: str) -> None:
        if not text:
            return
        self.out.write(text)
        self.out.flush()
        self.at_line_start = text.endswith("\n")

    def fresh_line(self) -> None:
        """Move to a new line, unless the cursor is already on one."""
        if not self.at_line_start:
            self.write("\n")

    def line(self, text: str, end: str = "\n") -> None:
        self.fresh_line()
        self.write(text + end)
