#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["websockets>=15,<18"]
# ///
"""Chat with a Rosetta agent in a terminal.

    CLI_PLUGIN_TOKEN=... uv run plugins/cli_chat.py --agent assistant --session default

ROSETTA_URL defaults to ws://127.0.0.1:8787/plugin/v1. Ctrl-C cancels the
active run, or quits when there is none. /reset clears the session history,
/quit exits.
"""

from __future__ import annotations

import argparse
import asyncio
import codecs
import contextlib
import json
import os
import signal
import sys
import unicodedata
import uuid
from typing import TextIO

from rosetta_plugin import ConnectionLost, FatalError, RosettaClient, RosettaError

FILTER = {"origin": "self", "types": ["run.*", "message.*", "tool.*"]}
DEFAULT_URL = "ws://127.0.0.1:8787/plugin/v1"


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


class Chat:
    def __init__(
        self,
        client: RosettaClient | None,
        agent: str,
        session: str,
        out: TextIO = sys.stdout,
    ) -> None:
        self.client = client
        self.agent, self.session, self.out = agent, session, out
        self.quit = asyncio.Event()
        self.last_cursor = -1
        self.delta_text: dict[str, str] = {}
        self.done_messages: set[str] = set()
        self.runs_with_message: set[str] = set()
        self.open_runs: list[str] = []
        self.finished_runs: set[str] = set()
        self.pending: dict[str, dict] = {}
        self.sending: set[str] = set()
        self.cancel_requested: set[str] = set()
        self.cancelled_runs: set[str] = set()
        self.tasks: set[asyncio.Task] = set()
        self._at_line_start = True
        self.writing: str | None = None  # message id of the last delta
        # One subscription per session, so two terminals can chat side by side.
        self.subscription = f"chat-{session}"

    def _prompt(self) -> None:
        if not self.open_runs and not self.pending and not self.quit.is_set():
            self._line("> ", end="")

    def _write(self, text: str) -> None:
        if not text:
            return
        self.out.write(text)
        self.out.flush()
        self._at_line_start = text.endswith("\n")

    def _line(self, text: str, end: str = "\n") -> None:
        if not self._at_line_start:
            self._write("\n")
        self._write(text + end)

    async def on_event(self, event: dict) -> None:
        cursor = event.get("cursor")
        if isinstance(cursor, int) and cursor <= self.last_cursor:
            await self._ack(cursor)  # it was already handled
            return
        # The subscription covers every session of this plugin. Core writes the
        # name as "<plugin>/<session>".
        if str(event.get("session", "")).partition("/")[2] != self.session:
            if isinstance(cursor, int):
                self.last_cursor = cursor
                await self._ack(cursor)
            return
        data = event.get("data")
        data = data if isinstance(data, dict) else {}
        run_id = event.get("run_id")
        run_id = run_id if isinstance(run_id, str) else ""
        kind = event.get("type")

        if kind == "message.delta":
            await self._delta(data)
        elif kind == "message.completed":
            self._message_completed(data, run_id)
        elif kind == "tool.started":
            self._line(
                f"[tool] {one_line(data.get('tool', '?'))} "
                f"{json_line(data.get('arguments', {}))}"
            )
        elif kind == "tool.completed":
            text = one_line(data.get("text", ""))
            suffix = f": {text}" if text else ""
            self._line(
                f"[tool] {one_line(data.get('tool', '?'))} "
                f"{one_line(data.get('outcome', '?'))}{suffix}"
            )
        elif kind in ("run.queued", "run.started"):
            self._add_run(run_id)
        elif kind == "run.suspended":
            self._add_run(run_id)
            self._line("[waiting for approval]")
        elif kind == "run.resumed":
            self._add_run(run_id)
            self._line("[resumed]")
        elif kind == "run.completed":
            if data.get("text") and run_id not in self.runs_with_message:
                if not self._at_line_start:
                    self._write("\n")
                self._write(safe_text(str(data["text"])))
                if not self._at_line_start:
                    self._write("\n")
            self._finish_run(run_id)
        elif kind == "run.failed":
            self._line(
                f"[failed] {one_line(data.get('code', 'unknown'))}: "
                f"{one_line(data.get('message', ''))}"
            )
            self._finish_run(run_id)
        elif kind == "run.cancelled":
            self._line("[cancelled]")
            self._finish_run(run_id)

        if isinstance(cursor, int):
            self.last_cursor = cursor
            await self._ack(cursor)

    async def _delta(self, data: dict) -> None:
        text = data.get("text")
        if not isinstance(text, str) or not text:
            return
        message_id = str(data.get("message_id", ""))
        if message_id in self.done_messages:
            return
        if message_id != self.writing:
            # Also after a core restart: the answer starts again as a new message.
            self.writing = message_id
            if not self._at_line_start:
                self._write("\n")
        self.delta_text[message_id] = self.delta_text.get(message_id, "") + text
        self._write(safe_text(text))

    def _message_completed(self, data: dict, run_id: str) -> None:
        text = data.get("text")
        text = text if isinstance(text, str) else ""
        message_id = str(data.get("message_id", ""))
        if message_id in self.done_messages:
            return
        seen = self.delta_text.pop(message_id, "")
        if not seen and text and not self._at_line_start:
            self._write("\n")
        if text.startswith(seen):
            self._write(safe_text(text[len(seen) :]))
        else:
            # The deltas did not match the final text; do not drop any of it.
            if not self._at_line_start:
                self._write("\n")
            self._write(safe_text(text))
        self.done_messages.add(message_id)
        if run_id:
            self.runs_with_message.add(run_id)
        if not self._at_line_start:
            self._write("\n")

    async def _ack(self, cursor: int) -> None:
        if self.client is None or cursor < 0:
            return
        try:
            await self.client.ack(self.subscription, cursor)
        except (ConnectionLost, TimeoutError):
            pass
        except RosettaError as exc:
            if exc.code in ("invalid", "not_found"):
                return  # an event from before a reconnect; core sends it again
            self._line(f"[ack failed] {exc.code}: {exc.message}")

    def _add_run(self, run_id: str) -> None:
        if run_id and run_id not in self.finished_runs and run_id not in self.open_runs:
            self.open_runs.append(run_id)

    def _finish_run(self, run_id: str) -> None:
        if run_id in self.open_runs:
            self.open_runs.remove(run_id)
        if run_id:
            self.finished_runs.add(run_id)
        self._prompt()

    def submit(self, text: str) -> asyncio.Task | None:
        """Start a run; return the background task, if this is a new request."""
        if self.client is None:
            return None
        request_id = f"cli-{uuid.uuid4().hex}"
        params = {
            "agent": self.agent,
            "session": self.session,
            "request_id": request_id,
            "input": [{"type": "text", "text": text}],
            "when_busy": "queue",
        }
        self.pending[request_id] = params
        task = asyncio.create_task(self._send_pending(request_id))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def _send_pending(self, request_id: str) -> None:
        if request_id in self.sending or self.client is None:
            return
        self.sending.add(request_id)
        try:
            while request_id in self.pending and not self.quit.is_set():
                try:
                    await self.client.wait_ready()
                    result = await self.client.request(
                        "run.start", self.pending[request_id], timeout=30
                    )
                except ConnectionLost:
                    try:
                        await self.client.wait_ready()
                    except ConnectionLost:
                        return
                    continue
                except TimeoutError:
                    self._line("[no reply from core; retrying]")
                    continue
                except RosettaError as exc:
                    self.pending.pop(request_id, None)
                    self._line(f"[cannot start] {exc.code}: {exc.message}")
                    self._prompt()
                    return
                self.pending.pop(request_id, None)
                result = result if isinstance(result, dict) else {}
                run_id = result.get("run_id")
                run_id = run_id if isinstance(run_id, str) else ""
                if request_id in self.cancel_requested:
                    self.cancel_requested.discard(request_id)
                    if run_id:
                        await self._cancel(run_id)
                    return
                self._add_run(run_id)
                if result.get("duplicate"):
                    self._line("[resent]")
                return
        finally:
            self.sending.discard(request_id)

    async def _cancel(self, run_id: str) -> None:
        if run_id in self.cancelled_runs or self.client is None:
            return
        self.cancelled_runs.add(run_id)
        try:
            await self.client.request("run.cancel", {"run_id": run_id}, timeout=15)
        except (ConnectionLost, TimeoutError):
            self._line("[cancel not sent; core is unreachable]")
        except RosettaError as exc:
            self._line(f"[cancel failed] {exc.code}: {exc.message}")
        else:
            self._line("[cancelling]")

    async def reset(self) -> None:
        if self.client is None:
            return
        try:
            await self.client.request(
                "session.reset", {"session": self.session}, timeout=15
            )
        except (ConnectionLost, TimeoutError):
            self._line("[reset failed] not connected")
        except RosettaError as exc:
            self._line(f"[reset failed] {exc.code}: {exc.message}")
        else:
            self._line("[session reset]")

    async def interrupt(self) -> None:
        """Ctrl-C: cancel a run if one is active, otherwise quit."""
        if self.open_runs:
            await self._cancel(self.open_runs[-1])
        elif self.pending and self.client is not None and self.client.connected:
            self.cancel_requested.update(self.pending)
            self._line("[cancel requested]")
        else:
            self.quit.set()

    async def repl(self, readline) -> None:
        self._prompt()
        while not self.quit.is_set():
            line = await readline()
            if line is None:
                break
            self._at_line_start = True  # the person pressed Enter
            command = line.strip()
            if not command:
                self._prompt()
                continue
            if command.startswith("/"):
                name, _, _rest = command.partition(" ")
                if name == "/quit":
                    break
                if name == "/reset":
                    await self.reset()
                else:
                    self._line(f"[unknown command] {one_line(name)}")
                self._prompt()
                continue
            self.submit(line)
        self.quit.set()

    async def stop(self) -> None:
        self.quit.set()
        for task in list(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)


async def amain(args: argparse.Namespace) -> int:
    token = os.environ.get("CLI_PLUGIN_TOKEN")
    if not token:
        print("error: CLI_PLUGIN_TOKEN is not set", file=sys.stderr)
        return 2
    url = os.environ.get("ROSETTA_URL", DEFAULT_URL)
    chat = Chat(None, args.agent, args.session)
    client = RosettaClient(
        url, token, "cli/0.1.0", on_event=chat.on_event, request_timeout=30
    )
    chat.client = client
    await client.subscribe(chat.subscription, FILTER)

    loop = asyncio.get_running_loop()
    reader = LineReader(loop)
    interrupting = False

    async def handle_interrupt() -> None:
        nonlocal interrupting
        try:
            await chat.interrupt()
        finally:
            interrupting = False

    def on_sigint() -> None:
        nonlocal interrupting
        if not interrupting:
            interrupting = True
            asyncio.create_task(handle_interrupt())

    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGINT, on_sigint)

    client_task = asyncio.create_task(client.run())
    repl_task = asyncio.create_task(chat.repl(reader.readline))
    quit_task = asyncio.create_task(chat.quit.wait())
    code = 0
    try:
        done, _ = await asyncio.wait(
            {client_task, repl_task, quit_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if client_task in done:
            try:
                await client_task
            except FatalError as exc:
                print(f"error: {exc}", file=sys.stderr)
                code = 1
            except Exception as exc:  # noqa: BLE001 - a terminal program reports it
                print(f"error: {exc!r}", file=sys.stderr)
                code = 1
    finally:
        await chat.stop()
        reader.close()
        await client.close()
        for task in (client_task, repl_task, quit_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(client_task, repl_task, quit_task, return_exceptions=True)
    return code


def main() -> int:
    parser = argparse.ArgumentParser(description="Chat with a Rosetta agent")
    parser.add_argument("--agent", default="assistant")
    parser.add_argument("--session", default="default")
    args = parser.parse_args()
    try:
        return asyncio.run(amain(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
