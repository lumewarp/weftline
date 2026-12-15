#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""Chat with a Weftline agent in a terminal.

    CLI_PLUGIN_TOKEN=... uv run plugins/cli/cli_chat.py --agent assistant --session default

WEFTLINE_URL defaults to ws://127.0.0.1:8787/plugin/v1. Set WORKSPACE_FILES_TOKEN
(and optionally WORKSPACE_URL, default http://127.0.0.1:8001) to enable /upload
and /download. /image attaches an uploaded image to the next message. Ctrl-C
cancels an active transfer, or cancels the active run, or quits when neither is
running. /reset clears the session history, /quit exits.

Input and output take separate paths: `repl` sends each line as a `run.start`
with `when_busy: "steer"`, and everything the agent says comes back through
`on_event`. While a run is active, a line is added to it instead of starting a
new run.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import getpass
import os
import signal
import sys
import uuid
from typing import TextIO

from cli_files import (
    AttachedImage,
    file_client_from_env,
    format_export_hint,
    format_input_parts,
    handle_download,
    handle_image,
    handle_upload,
)
from weftline_files import FileClient, UploadedFile
from weftline_plugin import ConnectionLost, FatalError, WeftlineClient, WeftlineError
from terminal import LineReader, Screen, json_line, one_line, safe_text

FILTER = {"origin": "self", "types": ["run.*", "message.*", "tool.*"]}
DEFAULT_URL = "ws://127.0.0.1:8787/plugin/v1"


class Chat:
    def __init__(
        self,
        client: WeftlineClient | None,
        agent: str,
        session: str,
        out: TextIO = sys.stdout,
        file_client: FileClient | None = None,
        user: str | None = None,
    ) -> None:
        self.client = client
        self.file_client = file_client
        self.agent, self.session = agent, session
        self.user = user or None
        self.screen = Screen(out)
        self.quit = asyncio.Event()
        # One subscription per session, so two terminals can chat side by side.
        self.subscription = f"chat-{session}"
        self.last_cursor = -1

        # Requests that core has not answered yet, by request id.
        self.pending: dict[str, dict] = {}
        self.pending_attachments: dict[str, list[UploadedFile]] = {}
        self.pending_images: dict[str, list[AttachedImage]] = {}
        self.attachments: list[UploadedFile] = []
        self.images: list[AttachedImage] = []
        self.active_transfer: asyncio.Task | None = None
        self.sending: set[str] = set()
        self.cancel_requested: set[str] = set()
        self.tasks: set[asyncio.Task] = set()

        # Runs that core has accepted, by run id.
        self.open_runs: list[str] = []
        self.finished_runs: set[str] = set()
        self.cancelled_runs: set[str] = set()
        self.runs_with_message: set[str] = set()

        # Streamed answers, by message id.
        self.delta_text: dict[str, str] = {}
        self.done_messages: set[str] = set()
        self.writing: str | None = None  # message id of the last delta

        self.handlers = {
            "run.queued": self._run_active,
            "run.started": self._run_active,
            "run.suspended": self._run_suspended,
            "run.resumed": self._run_resumed,
            "run.completed": self._run_completed,
            "run.failed": self._run_failed,
            "run.cancelled": self._run_cancelled,
            "message.delta": self._message_delta,
            "message.completed": self._message_completed,
            "run.steered": self._run_steered,
            "tool.started": self._tool_started,
            "tool.completed": self._tool_completed,
        }

    # --- What the person types ---

    async def repl(self, readline) -> None:
        self._prompt()
        while not self.quit.is_set():
            line = await readline()
            if line is None:
                break
            self.screen.at_line_start = True  # the person pressed Enter
            command = line.strip()
            if not command:
                if self.images:
                    self.submit("")
                else:
                    self._prompt()
                continue
            if command.startswith("/"):
                name, _, rest = command.partition(" ")
                if name == "/quit":
                    break
                if name == "/reset":
                    await self.reset()
                elif name == "/upload":
                    await self._run_transfer(
                        handle_upload(
                            self.file_client, rest, self.attachments, self.screen
                        )
                    )
                elif name == "/image":
                    await self._run_transfer(
                        handle_image(self.client, rest, self.images, self.screen),
                        label="image",
                    )
                elif name == "/download":
                    await self._run_transfer(
                        handle_download(self.file_client, rest, self.screen)
                    )
                else:
                    self.screen.line(f"[unknown command] {one_line(name)}")
                self._prompt()
                continue
            self.submit(line)
        self.quit.set()

    async def _run_transfer(self, coro, label: str = "file") -> None:
        task = asyncio.create_task(coro)
        self.active_transfer = task
        try:
            await task
        except asyncio.CancelledError:
            if self.quit.is_set():
                raise
            self.screen.line(f"[{label}] transfer cancelled")
        finally:
            if self.active_transfer is task:
                self.active_transfer = None

    def submit(self, text: str) -> asyncio.Task | None:
        """Start a run; return the background task, if this is a new request."""
        if self.client is None:
            return None
        request_id = f"cli-{uuid.uuid4().hex}"
        attached = list(self.attachments)
        self.attachments.clear()
        attached_images = list(self.images)
        self.images.clear()
        params = {
            "agent": self.agent,
            "session": self.session,
            "request_id": request_id,
            "input": format_input_parts(text, attached, attached_images),
            "when_busy": "steer",
        }
        if self.user:
            params["context"] = {"user_id": self.user}
        self.pending[request_id] = params
        if attached:
            self.pending_attachments[request_id] = attached
        if attached_images:
            self.pending_images[request_id] = attached_images
        task = asyncio.create_task(self._send_pending(request_id))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def reset(self) -> None:
        if self.client is None:
            return
        try:
            await self.client.request(
                "session.reset", {"session": self.session}, timeout=15
            )
        except (ConnectionLost, TimeoutError):
            self.screen.line("[reset failed] not connected")
        except WeftlineError as exc:
            self.screen.line(f"[reset failed] {exc.code}: {one_line(exc.message)}")
        else:
            self.screen.line("[session reset]")

    async def interrupt(self) -> None:
        """Ctrl-C: cancel an active transfer, or a run if active, otherwise quit."""
        if self.active_transfer is not None and not self.active_transfer.done():
            self.active_transfer.cancel()
            return
        if self.open_runs:
            await self._cancel(self.open_runs[-1])
        elif self.pending and self.client is not None and self.client.connected:
            self.cancel_requested.update(self.pending)
            self.screen.line("[cancel requested]")
        else:
            self.quit.set()

    def _prompt(self) -> None:
        if (
            self.active_transfer is None
            and not self.open_runs
            and not self.pending
            and not self.quit.is_set()
        ):
            self.screen.line("> ", end="")

    # --- What core sends back ---

    async def on_event(self, event: dict) -> None:
        cursor = event.get("cursor")
        cursor = cursor if isinstance(cursor, int) else None  # deltas have none
        if cursor is not None and cursor <= self.last_cursor:
            await self._ack(cursor)  # it was already handled
            return
        # The subscription covers every session of this plugin. Core writes the
        # name as "<plugin>/<session>".
        if str(event.get("session", "")).partition("/")[2] == self.session:
            handler = self.handlers.get(str(event.get("type")))
            if handler is not None:
                run_id, data = event.get("run_id"), event.get("data")
                handler(
                    run_id if isinstance(run_id, str) else "",
                    data if isinstance(data, dict) else {},
                )
        if cursor is not None:
            self.last_cursor = cursor
            await self._ack(cursor)

    def _run_active(self, run_id: str, data: dict) -> None:
        self._add_run(run_id)

    def _run_suspended(self, run_id: str, data: dict) -> None:
        self._add_run(run_id)
        self.screen.line("[waiting for approval]")

    def _run_resumed(self, run_id: str, data: dict) -> None:
        self._add_run(run_id)
        self.screen.line("[resumed]")

    def _run_completed(self, run_id: str, data: dict) -> None:
        if data.get("text") and run_id not in self.runs_with_message:
            self.screen.line(safe_text(str(data["text"])), end="")
            self.screen.fresh_line()
        self._finish_run(run_id)

    def _run_failed(self, run_id: str, data: dict) -> None:
        self.screen.line(
            f"[failed] {one_line(data.get('code', 'unknown'))}: "
            f"{one_line(data.get('message', ''))}"
        )
        self._finish_run(run_id)

    def _run_cancelled(self, run_id: str, data: dict) -> None:
        self.screen.line("[cancelled]")
        self._finish_run(run_id)

    def _run_steered(self, run_id: str, data: dict) -> None:
        self._add_run(run_id)
        self.screen.line("[steered] added to the running answer")

    def _message_delta(self, run_id: str, data: dict) -> None:
        text = data.get("text")
        if not isinstance(text, str) or not text:
            return
        message_id = str(data.get("message_id", ""))
        if message_id in self.done_messages:
            return
        if message_id != self.writing:
            # Also after a core restart: the answer starts again as a new message.
            self.writing = message_id
            self.screen.fresh_line()
        self.delta_text[message_id] = self.delta_text.get(message_id, "") + text
        self.screen.write(safe_text(text))

    def _message_completed(self, run_id: str, data: dict) -> None:
        text = data.get("text")
        text = text if isinstance(text, str) else ""
        message_id = str(data.get("message_id", ""))
        if message_id in self.done_messages:
            return
        seen = self.delta_text.pop(message_id, "")
        if not seen and text:
            self.screen.fresh_line()
        if text.startswith(seen):
            self.screen.write(safe_text(text[len(seen) :]))
        else:
            # The deltas did not match the final text; do not drop any of it.
            self.screen.line(safe_text(text), end="")
        self.done_messages.add(message_id)
        if run_id:
            self.runs_with_message.add(run_id)
        self.screen.fresh_line()

    def _tool_started(self, run_id: str, data: dict) -> None:
        self.screen.line(
            f"[tool] {one_line(data.get('tool', '?'))} "
            f"{json_line(data.get('arguments', {}))}"
        )

    def _tool_completed(self, run_id: str, data: dict) -> None:
        text = one_line(data.get("text", ""))
        suffix = f": {text}" if text else ""
        self.screen.line(
            f"[tool] {one_line(data.get('tool', '?'))} "
            f"{one_line(data.get('outcome', '?'))}{suffix}"
        )
        hint = format_export_hint(
            data.get("tool"), data.get("outcome"), data.get("text")
        )
        if hint is not None:
            self.screen.line(hint)

    def _add_run(self, run_id: str) -> None:
        if run_id and run_id not in self.finished_runs and run_id not in self.open_runs:
            self.open_runs.append(run_id)

    def _finish_run(self, run_id: str) -> None:
        if run_id in self.open_runs:
            self.open_runs.remove(run_id)
        if run_id:
            self.finished_runs.add(run_id)
        self._prompt()

    # --- Requests to core, and what to do when the connection drops ---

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
                    self.screen.line("[no reply from core; retrying]")
                    continue
                except WeftlineError as exc:
                    params = self.pending.pop(request_id, None) or {}
                    restored = self.pending_attachments.pop(request_id, [])
                    restored_images = self.pending_images.pop(request_id, [])
                    was_cancelled = request_id in self.cancel_requested
                    self.cancel_requested.discard(request_id)
                    if (
                        restored_images
                        and exc.code in ("invalid", "not_found")
                        and not was_cancelled
                    ):
                        # Sending the text alone would ask something else than the
                        # person meant, so show it again and let them decide.
                        self.screen.line(
                            f"[image] message not sent ({exc.code}: "
                            f"{one_line(exc.message)})"
                        )
                        for part in params.get("input", []):
                            if part["type"] == "text":
                                self.screen.line(f"[image] your text was: {one_line(part['text'])}")
                        if restored:
                            self.attachments = restored + self.attachments
                        self._prompt()
                        return
                    if restored:
                        self.attachments = restored + self.attachments
                    if restored_images:
                        self.images = restored_images + self.images
                    self.screen.line(f"[cannot start] {exc.code}: {one_line(exc.message)}")
                    self._prompt()
                    return
                self.pending.pop(request_id, None)
                self.pending_attachments.pop(request_id, None)
                self.pending_images.pop(request_id, None)
                result = result if isinstance(result, dict) else {}
                run_id = result.get("run_id")
                run_id = run_id if isinstance(run_id, str) else ""
                steered = result.get("steered") is True
                # A steered reply names the active run. Register it only if it is
                # new to us; never start a second open run for it.
                self._add_run(run_id)
                already_finished = bool(run_id) and run_id in self.finished_runs
                if request_id in self.cancel_requested:
                    self.cancel_requested.discard(request_id)
                    # Cancelling an unconfirmed line that joined an existing active
                    # run must not cancel that run; only a new run from this line.
                    if run_id and not steered:
                        await self._cancel(run_id)
                    if already_finished or not run_id:
                        self._prompt()
                    return
                if result.get("duplicate"):
                    self.screen.line("[resent]")
                if already_finished or not run_id:
                    self._prompt()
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
            self.screen.line("[cancel not sent; core is unreachable]")
        except WeftlineError as exc:
            self.screen.line(f"[cancel failed] {exc.code}: {one_line(exc.message)}")
        else:
            self.screen.line("[cancelling]")

    async def _ack(self, cursor: int) -> None:
        if self.client is None or cursor < 0:
            return
        try:
            await self.client.ack(self.subscription, cursor)
        except (ConnectionLost, TimeoutError):
            pass
        except WeftlineError as exc:
            if exc.code in ("invalid", "not_found"):
                return  # an event from before a reconnect; core sends it again
            self.screen.line(f"[ack failed] {exc.code}: {one_line(exc.message)}")

    async def stop(self) -> None:
        self.quit.set()
        if self.active_transfer is not None and not self.active_transfer.done():
            self.active_transfer.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.active_transfer
        for task in list(self.tasks):
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)


async def amain(args: argparse.Namespace) -> int:
    token = os.environ.get("CLI_PLUGIN_TOKEN")
    if not token:
        print("error: CLI_PLUGIN_TOKEN is not set", file=sys.stderr)
        return 2
    try:
        file_client = file_client_from_env()
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    url = os.environ.get("WEFTLINE_URL", DEFAULT_URL)
    chat = Chat(None, args.agent, args.session, file_client=file_client, user=args.user)
    client = WeftlineClient(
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
        for task in done - {quit_task}:
            try:
                await task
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


def _default_user() -> str:
    try:
        return getpass.getuser()
    except (KeyError, OSError):
        return ""


def main() -> int:
    parser = argparse.ArgumentParser(description="Chat with a Weftline agent")
    parser.add_argument("--agent", default="assistant")
    parser.add_argument("--session", default="default")
    parser.add_argument("--user", default=_default_user())
    args = parser.parse_args()
    try:
        return asyncio.run(amain(args))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
