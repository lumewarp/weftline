#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""Approve Weftline `tool.before` hooks at a terminal.

    APPROVAL_PLUGIN_TOKEN=... uv run plugins/approval/approval.py

WEFTLINE_URL defaults to ws://127.0.0.1:8787/plugin/v1. Open requests are
kept in APPROVAL_STATE (default .weftline-approval.json) before the plugin
answers `suspend`, so a restart does not forget them.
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
import termios
import unicodedata
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TextIO

from weftline_plugin import ConnectionLost, FatalError, WeftlineClient, WeftlineError

STATE_VERSION = 1
DEFAULT_STATE = ".weftline-approval.json"
DEFAULT_URL = "ws://127.0.0.1:8787/plugin/v1"
SUSPEND_SECONDS = 60 * 60


def utcnow() -> datetime:
    return datetime.now(UTC)


def isoformat(value: datetime) -> str:
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_time(text: object) -> datetime:
    if not isinstance(text, str):
        raise ValueError("not a timestamp")
    return datetime.fromisoformat(text)


def safe_line(value: object) -> str:
    out: list[str] = []
    for ch in str(value):
        code = ord(ch)
        if ch == "\n":
            out.append("\\n")
        elif ch == "\t":
            out.append("\\t")
        elif code < 0x20 or 0x7F <= code <= 0x9F:
            out.append(f"\\x{code:02x}")
        elif unicodedata.category(ch) in ("Cf", "Zl", "Zp"):
            # Invisible or reordering: the prompt must show what is really sent.
            out.append(f"\\u{code:04x}")
        else:
            out.append(ch)
    return "".join(out)


def json_line(value: object) -> str:
    try:
        return safe_line(json.dumps(value, ensure_ascii=False, sort_keys=True))
    except (TypeError, ValueError):
        return safe_line(repr(value))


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

    def discard(self) -> None:
        """Forget everything typed so far, but not the end of the input."""
        self.buf = ""
        with contextlib.suppress(termios.error):  # not a terminal
            termios.tcflush(self.fd, termios.TCIFLUSH)
        while not self.lines.empty():
            if self.lines.get_nowait() is None:
                self.lines.put_nowait(None)
                return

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


class Approval:
    def __init__(
        self,
        client: WeftlineClient | None,
        state_path: Path,
        *,
        readline: Callable[[], Awaitable[str | None]],
        discard: Callable[[], None] = lambda: None,
        out: TextIO = sys.stdout,
        by: str = "terminal",
        suspend_seconds: int = SUSPEND_SECONDS,
    ) -> None:
        self.client = client
        self.state_path = state_path
        self.readline = readline
        self.discard = discard
        self.out = out
        self.by = by
        self.suspend_seconds = suspend_seconds
        self.records = self._load()
        self.quit = asyncio.Event()
        self.prompted = asyncio.Event()
        self.dropped = asyncio.Event()
        self.queued: asyncio.Queue[str] = asyncio.Queue()
        self.queued_ids: set[str] = set()
        self.active: set[str] = set()
        self.resolving: set[str] = set()
        self.tasks: set[asyncio.Task] = set()
        self.prompt_task: asyncio.Task | None = None

    def start(self) -> None:
        self.prompt_task = asyncio.create_task(self._prompt_loop())
        self._resume_open()

    async def stop(self) -> None:
        self.quit.set()
        if self.prompt_task is not None:
            self.prompt_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self.prompt_task
        for task in list(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)

    async def on_hook(self, params: dict) -> dict:
        hook_id = params.get("hook_id")
        if not isinstance(hook_id, str) or not hook_id:
            raise WeftlineError("invalid", "hook.call has no hook_id")
        record = self.records.get(hook_id)
        if record is not None:
            if record.get("status") == "resolved":
                return self._decision(record)
            if self._expired(record):
                self._show_expired(hook_id, record)
                self._drop(hook_id)
                return {"action": "block", "reason": "approval request expired"}
            return {"action": "suspend", "expires_at": record["expires_at"]}

        expires_at = isoformat(utcnow() + timedelta(seconds=self.suspend_seconds))
        self.records[hook_id] = {
            "params": params,
            "expires_at": expires_at,
            "status": "open",
        }
        self._save()  # durable before we tell core "suspend"
        self._enqueue(hook_id)
        return {"action": "suspend", "expires_at": expires_at}

    async def on_ready(self) -> None:
        for hook_id, record in list(self.records.items()):
            if record.get("status") == "resolved" and not record.get("confirmed"):
                self._spawn(self._resolve(hook_id))

    def _decision(self, record: dict) -> dict:
        action = record.get("action")
        if action not in ("continue", "block"):
            action = "block"
        result = {"action": action}
        if action == "block":
            result["reason"] = record.get("reason") or "denied at the terminal"
        return result

    def _resume_open(self) -> None:
        for hook_id, record in list(self.records.items()):
            if record.get("status") == "resolved":
                continue
            if self._expired(record):
                self._show_expired(hook_id, record)
                self._drop(hook_id)
            else:
                self._enqueue(hook_id)

    def _enqueue(self, hook_id: str) -> None:
        if hook_id in self.queued_ids or hook_id in self.active:
            return
        self.queued_ids.add(hook_id)
        self.queued.put_nowait(hook_id)

    async def _prompt_loop(self) -> None:
        while not self.quit.is_set():
            hook_id = await self.queued.get()
            self.queued_ids.discard(hook_id)
            record = self.records.get(hook_id)
            if record is None or record.get("status") != "open":
                continue
            self.active.add(hook_id)
            try:
                # A `y` typed before this request was shown must not approve it.
                self.discard()
                self._show(hook_id, record)
                line = await self.readline()
            finally:
                self.active.discard(hook_id)
            if line is None:
                self.quit.set()
                return
            record = self.records.get(hook_id)
            if record is None or record.get("status") != "open":
                continue
            if self._expired(record):
                self._show_expired(hook_id, record)
                self._drop(hook_id)
                continue

            if line.strip().lower() == "y":
                action, reason = "continue", ""
            else:
                action = "block"
                stripped = line.strip()
                reason = "denied at the terminal"
                if stripped[:1].lower() == "n" and stripped[1:].strip():
                    reason = stripped[1:].strip()
            record["status"] = "resolved"
            record["action"] = action
            record["reason"] = reason
            record["confirmed"] = False
            self._save()
            self._spawn(self._resolve(hook_id))

    def _show(self, hook_id: str, record: dict) -> None:
        params = record.get("params")
        params = params if isinstance(params, dict) else {}
        data = params.get("data")
        data = data if isinstance(data, dict) else {}
        self._print("===== approval needed =====")
        self._print(f"hook:      {safe_line(hook_id)}")
        self._print(f"agent:     {safe_line(params.get('agent', '?'))}")
        self._print(f"tool:      {safe_line(data.get('tool', '?'))}")
        self._print(f"arguments: {json_line(data.get('arguments', {}))}")
        self._print(f"bound:     {json_line(data.get('bound', {}))}")
        self._print(f"expires:   {safe_line(record.get('expires_at', '?'))}")
        self._print("Approve? type y and Enter; anything else blocks.")
        self.prompted.set()

    def _show_expired(self, hook_id: str, record: dict) -> None:
        self._print(
            f"[approval] {safe_line(hook_id)} expired at "
            f"{safe_line(record.get('expires_at', '?'))}; dropped"
        )
        self.prompted.set()

    async def _resolve(self, hook_id: str) -> None:
        if hook_id in self.resolving or self.client is None:
            return
        record = self.records.get(hook_id)
        if (
            record is None
            or record.get("status") != "resolved"
            or record.get("confirmed")
        ):
            return
        if self._expired(record):
            self._show_expired(hook_id, record)
            self._drop(hook_id)
            return
        self.resolving.add(hook_id)
        try:
            params = {
                "hook_id": hook_id,
                "action": record.get("action", "block"),
                "by": self.by,
            }
            if params["action"] == "block":
                params["reason"] = record.get("reason") or "denied at the terminal"
            try:
                await self.client.request("hook.resolve", params, timeout=15)
                record["confirmed"] = True
                self._save()
                self._print(f"[approval] {safe_line(hook_id)}: {record['action']}")
            except WeftlineError as exc:
                if exc.code in ("already_resolved", "not_found"):
                    self._print(f"[approval] {safe_line(hook_id)}: {exc.code}; dropped")
                    self._drop(hook_id)
                else:
                    self._print(
                        f"[approval] {safe_line(hook_id)}: resolve failed: "
                        f"{exc.code}: {safe_line(exc.message)}"
                    )
            except (ConnectionLost, TimeoutError):
                self._print(
                    f"[approval] {safe_line(hook_id)}: core unreachable; will retry"
                )
        finally:
            self.resolving.discard(hook_id)

    def _drop(self, hook_id: str) -> None:
        if hook_id in self.records:
            del self.records[hook_id]
            self._save()
            self.dropped.set()

    def _expired(self, record: dict) -> bool:
        try:
            return utcnow() >= parse_time(record.get("expires_at"))
        except (TypeError, ValueError):
            return True

    def _load(self) -> dict:
        if not self.state_path.exists():
            return {}
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise SystemExit(f"cannot read approval state {self.state_path}: {exc}")
        requests = payload.get("requests") if isinstance(payload, dict) else None
        if not isinstance(requests, dict):
            raise SystemExit(
                f"approval state {self.state_path} is not a Weftline state file"
            )
        return {str(k): v for k, v in requests.items() if isinstance(v, dict)}

    def _save(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_name(self.state_path.name + ".tmp")
        payload = {"version": STATE_VERSION, "requests": self.records}
        tmp.unlink(missing_ok=True)
        # Tool arguments may be private.
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with open(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.state_path)

    def _print(self, text: str) -> None:
        print(text, file=self.out, flush=True)

    def _spawn(self, coro: Awaitable[None]) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task


async def amain(args: argparse.Namespace) -> int:
    token = os.environ.get("APPROVAL_PLUGIN_TOKEN")
    if not token:
        print("error: APPROVAL_PLUGIN_TOKEN is not set", file=sys.stderr)
        return 2
    url = os.environ.get("WEFTLINE_URL", DEFAULT_URL)
    state_path = Path(os.environ.get("APPROVAL_STATE", DEFAULT_STATE))
    loop = asyncio.get_running_loop()
    reader = LineReader(loop)
    approval = Approval(
        None,
        state_path,
        readline=reader.readline,
        discard=reader.discard,
        by=os.environ.get("APPROVAL_BY", "terminal"),
    )
    client = WeftlineClient(
        url,
        token,
        "approval/0.1.0",
        hooks=["tool.before"],
        on_hook=approval.on_hook,
        on_ready=approval.on_ready,
        request_timeout=30,
    )
    approval.client = client

    def on_sigint() -> None:
        approval.quit.set()
        reader.close()

    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGINT, on_sigint)

    approval.start()
    client_task = asyncio.create_task(client.run())
    quit_task = asyncio.create_task(approval.quit.wait())
    code = 0
    try:
        done, _ = await asyncio.wait(
            {client_task, quit_task}, return_when=asyncio.FIRST_COMPLETED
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
        await approval.stop()
        reader.close()
        await client.close()
        for task in (client_task, quit_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(client_task, quit_task, return_exceptions=True)
    return code


def main() -> int:
    parser = argparse.ArgumentParser(description="Approve Weftline tool calls")
    args = parser.parse_args()
    try:
        return asyncio.run(amain(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
