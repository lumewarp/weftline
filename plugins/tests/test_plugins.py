#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin", "websockets>=15,<18", "mcp>=1.30,<2"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""Tests for the example plugins, run with:

    uv run plugins/tests/test_plugins.py

The fake core is written from docs/protocol.md. Every test has a timeout and
uses events/queues rather than fixed sleeps.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import io
import json
import os
import pty
import signal
import socket
import sys
import tempfile
import threading
import unittest
from collections.abc import Awaitable, Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from weftline_plugin import (
    MAX_IMAGE_BYTES,
    ConnectionLost,
    FatalError,
    WeftlineClient,
    WeftlineError,
)
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

PLUGINS = Path(__file__).resolve().parents[1]
WORKTREE = PLUGINS.parent
sys.path[:0] = [str(PLUGINS / "approval"), str(PLUGINS / "cli")]

import approval as approval_module  # noqa: E402
from approval import Approval  # noqa: E402
from cli_chat import FILTER, Chat, safe_text  # noqa: E402

HOOK_PARAMS = {
    "hook_id": "hook_77",
    "point": "tool.before",
    "mode": "gate",
    "agent": "assistant",
    "run_id": "run_1",
    "session": "cli/default",
    "context": {},
    "timeout_ms": 5000,
    "data": {
        "tool": "demo.deploy",
        "arguments": {"service": "api", "version": "v2"},
        "bound": {"requested_by": "operator"},
    },
}


def async_test(timeout: float = 20) -> Callable:
    def decorate(fn: Callable) -> Callable:
        def wrapper(self: unittest.TestCase) -> None:
            async def run() -> None:
                await asyncio.wait_for(fn(self), timeout)

            try:
                asyncio.run(run())
            except TimeoutError:
                self.fail(f"{fn.__name__} timed out after {timeout}s")

        wrapper.__name__ = fn.__name__
        wrapper.__doc__ = fn.__doc__
        return wrapper

    return decorate


async def start_client(core: FakeCore, client: WeftlineClient) -> asyncio.Task:
    task = asyncio.create_task(client.run())
    await asyncio.wait_for(client.wait_ready(), 5)
    return task


async def stop_client(client: WeftlineClient, task: asyncio.Task) -> None:
    await client.close()
    with contextlib.suppress(
        FatalError, ConnectionLost, asyncio.CancelledError, TimeoutError
    ):
        await asyncio.wait_for(task, 5)


def make_chat(core: FakeCore) -> tuple[Chat, WeftlineClient, io.StringIO]:
    out = io.StringIO()
    chat = Chat(None, "assistant", "default", out=out)
    client = WeftlineClient(
        core.url,
        core.token,
        "cli/0.1.0",
        on_event=chat.on_event,
        initial_backoff=0.01,
        max_backoff=0.05,
    )
    chat.client = client
    return chat, client, out


SUBSCRIPTION = "chat-default"


class FakeCore:
    """A small core that implements just enough of the protocol for the tests."""

    def __init__(self, token: str = "secret", plugin: str = "cli") -> None:
        self.token = token
        self.plugin = plugin
        self.server: Any = None
        self.port = 0
        self.url = ""
        self.connections: list[Any] = []
        self.tasks: set[asyncio.Task] = set()
        self.handshake_queue: asyncio.Queue = asyncio.Queue()
        self.subscribe_queue: asyncio.Queue = asyncio.Queue()
        self.ack_queue: asyncio.Queue = asyncio.Queue()
        self.run_start_queue: asyncio.Queue = asyncio.Queue()
        self.cancel_queue: asyncio.Queue = asyncio.Queue()
        self.reset_queue: asyncio.Queue = asyncio.Queue()
        self.resolve_queue: asyncio.Queue = asyncio.Queue()
        self.handshakes: list[dict] = []
        self.subscribes: list[dict] = []
        self.acks: list[tuple[str, int]] = []
        self.run_starts: list[dict] = []
        self.cancels: list[dict] = []
        self.resets: list[dict] = []
        self.resolves: list[dict] = []
        self.runs: dict[str, dict] = {}
        self.events: list[dict] = []
        self.next_cursor = 1
        self.acked: dict[str, int] = {}
        self.sub_filters: dict[str, dict] = {}
        self.next_core_id = 1
        self.pending_core: dict[int, tuple[Any, asyncio.Future]] = {}
        self.init_gate: asyncio.Event | None = None
        self.reject_initialize: str | None = None
        self.drop_run_start_reply = False
        self.run_start_error: str | None = None
        self.resolve_error: str | None = None
        self.reset_error: str | None = None
        self.auto_cancel_event = True
        self.steer_run_id: str | None = None
        self.steer_status = "running"
        self.run_start_gate: asyncio.Event | None = None

    async def start(self) -> None:
        self.server = await serve(
            self._handler,
            "127.0.0.1",
            0,
            process_request=self._process_request,
            max_size=8 * 1024 * 1024,
        )
        self.port = self.server.sockets[0].getsockname()[1]
        self.url = f"ws://127.0.0.1:{self.port}/plugin/v1"

    async def stop(self) -> None:
        for task in list(self.tasks):
            task.cancel()
        for ws in list(self.connections):
            with contextlib.suppress(Exception):
                await ws.close()
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)

    def _process_request(self, connection: Any, request: Any) -> Any:
        if request.headers.get("Authorization") != f"Bearer {self.token}":
            return connection.respond(401, "invalid token\n")
        return None

    async def _handler(self, ws: Any) -> None:
        self.connections.append(ws)
        try:
            async for raw in ws:
                try:
                    message = json.loads(raw)
                except (TypeError, ValueError):
                    continue
                self._spawn(self._handle_message(ws, message))
        except ConnectionClosed:
            pass
        finally:
            for req_id, (conn, future) in list(self.pending_core.items()):
                if conn is ws:
                    self.pending_core.pop(req_id, None)
                    if not future.done():
                        future.set_exception(ConnectionLost("core connection closed"))

    def _spawn(self, coro: Awaitable) -> None:
        task = asyncio.create_task(coro)
        self.tasks.add(task)

        def done(finished: asyncio.Task) -> None:
            self.tasks.discard(finished)
            if not finished.cancelled():
                finished.exception()

        task.add_done_callback(done)

    async def _handle_message(self, ws: Any, message: dict) -> None:
        if "method" in message and "id" in message:
            method = message["method"]
            if method == "initialize":
                await self._initialize(ws, message)
            elif method == "events.subscribe":
                await self._subscribe(ws, message)
            elif method == "events.ack":
                await self._ack(ws, message)
            elif method == "run.start":
                await self._run_start(ws, message)
            elif method == "run.cancel":
                await self._run_cancel(ws, message)
            elif method == "session.reset":
                await self._session_reset(ws, message)
            elif method == "hook.resolve":
                await self._resolve(ws, message)
            else:
                await self._error(ws, message["id"], "not_found", "unknown method")
        elif "id" in message:
            pending = self.pending_core.pop(message["id"], None)
            if pending is None:
                return
            _, future = pending
            if future.done():
                return
            if "error" in message:
                error = message["error"]
                data = error.get("data") if isinstance(error, dict) else None
                code = data.get("code") if isinstance(data, dict) else "jsonrpc"
                future.set_exception(WeftlineError(code, str(error.get("message"))))
            else:
                future.set_result(message.get("result"))

    async def _initialize(self, ws: Any, message: dict) -> None:
        self.handshakes.append(message.get("params", {}))
        self.handshake_queue.put_nowait(message.get("params", {}))
        if self.init_gate is not None:
            await self.init_gate.wait()
        if self.reject_initialize is not None:
            await self._error(ws, message["id"], self.reject_initialize, "denied")
            await ws.close()
            return
        await self._result(
            ws,
            message["id"],
            {
                "version": 1,
                "plugin": self.plugin,
                "agents": [],
                "observe": [],
                "permissions": ["subscribe", "hook:tool.before"],
            },
        )

    async def _subscribe(self, ws: Any, message: dict) -> None:
        params = message.get("params", {})
        name = params.get("name")
        filter_ = params.get("filter", {})
        if name in self.sub_filters and self.sub_filters[name] != filter_:
            await self._error(ws, message["id"], "conflict", "filter changed")
            return
        first = name not in self.sub_filters
        self.sub_filters[name] = filter_
        self.subscribes.append(params)
        self.subscribe_queue.put_nowait(params)
        await self._result(ws, message["id"], {})
        if first:
            if params.get("from") == "earliest":
                self.acked.setdefault(name, 0)
            else:
                self.acked.setdefault(name, self.next_cursor - 1)
        for stored in list(self.events):
            event = stored["params"]
            if event["subscription"] != name:
                continue
            if event["cursor"] > self.acked.get(name, 0):
                await self._send(
                    ws, {"jsonrpc": "2.0", "method": "event", "params": event}
                )

    async def _ack(self, ws: Any, message: dict) -> None:
        params = message.get("params", {})
        name = str(params.get("name"))
        cursor = int(params.get("cursor", 0))
        self.acks.append((name, cursor))
        self.ack_queue.put_nowait((name, cursor))
        self.acked[name] = max(self.acked.get(name, 0), cursor)
        await self._result(ws, message["id"], {})

    async def _run_start(self, ws: Any, message: dict) -> None:
        params = message.get("params", {})
        request_id = params.get("request_id")
        self.run_starts.append(params)
        self.run_start_queue.put_nowait(params)
        if self.run_start_error is not None:
            code = self.run_start_error
            self.run_start_error = None
            await self._error(ws, message["id"], code, "test error")
            return
        if request_id in self.runs:
            existing = self.runs[request_id]
            if existing["params"] != params:
                await self._error(ws, message["id"], "conflict", "request_id reused")
                return
            if self.drop_run_start_reply:
                self.drop_run_start_reply = False
                await ws.close(code=1011, reason="lost reply")
                return
            reply = {
                "run_id": existing["run_id"],
                "status": existing["status"],
                "duplicate": True,
            }
            if "steered" in existing:
                reply["steered"] = existing["steered"]
            if self.run_start_gate is not None:
                await self.run_start_gate.wait()
            await self._result(ws, message["id"], reply)
            return
        steering = params.get("when_busy") == "steer"
        if steering and self.steer_run_id is not None:
            run_id = self.steer_run_id
            status = self.steer_status
            steered: bool | None = True
        else:
            run_id = f"run_{len(self.runs) + 1}"
            status = "queued"
            steered = False if steering else None
        session = f"{self.plugin}/{params.get('session', 'default')}"
        entry: dict[str, Any] = {
            "run_id": run_id,
            "params": params,
            "status": status,
            "session": session,
        }
        if steered is not None:
            entry["steered"] = steered
        self.runs[request_id] = entry
        if self.drop_run_start_reply:
            self.drop_run_start_reply = False
            await ws.close(code=1011, reason="lost reply")
            return
        reply = {"run_id": run_id, "status": status, "duplicate": False}
        if steered is not None:
            reply["steered"] = steered
        if self.run_start_gate is not None:
            await self.run_start_gate.wait()
        await self._result(ws, message["id"], reply)

    async def _run_cancel(self, ws: Any, message: dict) -> None:
        params = message.get("params", {})
        self.cancels.append(params)
        self.cancel_queue.put_nowait(params)
        run_id = params.get("run_id")
        session = "cli/default"
        for run in self.runs.values():
            if run["run_id"] == run_id:
                session = run["session"]
        await self._result(ws, message["id"], {"run_id": run_id, "status": "cancelled"})
        if self.auto_cancel_event:
            await self.send_event("run.cancelled", {}, run_id=run_id, session=session)

    async def _session_reset(self, ws: Any, message: dict) -> None:
        self.resets.append(message.get("params", {}))
        self.reset_queue.put_nowait(message.get("params", {}))
        if self.reset_error is not None:
            await self._error(ws, message["id"], self.reset_error, "test error")
        else:
            await self._result(ws, message["id"], {})

    async def _resolve(self, ws: Any, message: dict) -> None:
        params = message.get("params", {})
        self.resolves.append(params)
        self.resolve_queue.put_nowait(params)
        if self.resolve_error is not None:
            code = self.resolve_error
            self.resolve_error = None
            await self._error(ws, message["id"], code, "test error")
        else:
            await self._result(ws, message["id"], {})

    async def _result(self, ws: Any, req_id: Any, result: Any) -> None:
        await self._send(ws, {"jsonrpc": "2.0", "id": req_id, "result": result})

    async def _error(self, ws: Any, req_id: Any, code: str, message: str) -> None:
        await self._send(
            ws,
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32000, "message": message, "data": {"code": code}},
            },
        )

    async def _send(self, ws: Any, message: dict) -> None:
        try:
            await ws.send(json.dumps(message, ensure_ascii=False))
        except (ConnectionClosed, OSError):
            pass

    async def _send_latest(self, message: dict) -> None:
        if not self.connections:
            return
        await self._send(self.connections[-1], message)

    async def send_event(
        self,
        event_type: str,
        data: dict,
        *,
        run_id: str = "run_1",
        session: str = "cli/default",
        subscription: str = SUBSCRIPTION,
        with_cursor: bool = True,
    ) -> dict:
        params: dict[str, Any] = {
            "subscription": subscription,
            "type": event_type,
            "time": "2026-12-12T04:00:00Z",
            "agent": "assistant",
            "session": session,
            "run_id": run_id,
            "data": data,
        }
        if with_cursor:
            params["cursor"] = self.next_cursor
            self.next_cursor += 1
            self.events.append({"params": params})
        if self.subscribes:
            await self._send_latest(
                {"jsonrpc": "2.0", "method": "event", "params": params}
            )
        return params

    async def resend_event(self, params: dict) -> None:
        await self._send_latest({"jsonrpc": "2.0", "method": "event", "params": params})

    async def close_latest(self) -> None:
        if self.connections:
            await self.connections[-1].close(code=1011, reason="test disconnect")

    async def call_hook(self, params: dict, timeout: float = 5) -> dict:
        ws = self.connections[-1]
        req_id = self.next_core_id
        self.next_core_id += 1
        future = asyncio.get_running_loop().create_future()
        self.pending_core[req_id] = (ws, future)
        await ws.send(
            json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "hook.call",
                    "params": params,
                }
            )
        )
        return await asyncio.wait_for(future, timeout)


class FakeBlobServer:
    """Threaded HTTP server implementing POST /v1/blobs for client/CLI tests."""

    def __init__(self, token: str = "blob-secret") -> None:
        self.token = token
        self.uploads: list[dict[str, Any]] = []
        self.next_id = 1
        self.error: tuple[int, str, str] | None = None
        self.redirect_to: str | None = None
        self.upload_gate: threading.Event | None = None
        self.upload_started = threading.Event()
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.port = 0

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        parent = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                pass

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                self.close_connection = True

            def do_POST(self) -> None:
                content_length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(content_length) if content_length else b""
                parent.uploads.append(
                    {
                        "path": self.path,
                        "authorization": self.headers.get("Authorization", ""),
                        "content_type": self.headers.get("Content-Type", ""),
                        "body": body,
                    }
                )
                if parent.redirect_to is not None:
                    self.send_response(302)
                    self.send_header("Location", parent.redirect_to)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    return
                if parent.upload_gate is not None:
                    parent.upload_started.set()
                    parent.upload_gate.wait(timeout=10)
                if self.path != "/v1/blobs":
                    self._send_json(
                        404, {"error": {"code": "not_found", "message": "not found"}}
                    )
                    return
                if self.headers.get("Authorization") != f"Bearer {parent.token}":
                    self._send_json(
                        401,
                        {
                            "error": {
                                "code": "unauthorized",
                                "message": "missing or invalid bearer token",
                            }
                        },
                    )
                    return
                if parent.error is not None:
                    status, code, message = parent.error
                    self._send_json(status, {"error": {"code": code, "message": message}})
                    return
                mime = self.headers.get("Content-Type", "")
                blob_id = f"blob_{parent.next_id}"
                parent.next_id += 1
                self._send_json(
                    201,
                    {"blob_id": blob_id, "mime_type": mime, "size": len(body)},
                )

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self.upload_gate is not None:
            self.upload_gate.set()
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> FakeBlobServer:
        self.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()


class UploadImageTests(unittest.TestCase):
    PNG = b"\x89PNG\r\n\x1a\n" + b"png-payload"
    JPEG = b"\xff\xd8\xff\xe0" + b"jpeg-payload"
    WEBP = b"RIFF\x18\x00\x00\x00WEBP" + b"webp-payload"

    def _client(self, server: FakeBlobServer, token: str | None = None) -> WeftlineClient:
        return WeftlineClient(
            f"ws://127.0.0.1:{server.port}/plugin/v1",
            token if token is not None else server.token,
            "test/0.1.0",
        )

    @async_test()
    async def test_upload_image_detects_type_from_bytes_and_derives_http_url(
        self,
    ) -> None:
        with FakeBlobServer() as srv, tempfile.TemporaryDirectory() as tmp:
            misleading = Path(tmp) / "looks like jpeg.jpg"
            misleading.write_bytes(self.PNG)
            client = self._client(srv)

            self.assertEqual(await client.upload_image(misleading), "blob_1")
            self.assertEqual(len(srv.uploads), 1)
            upload = srv.uploads[0]
            self.assertEqual(upload["path"], "/v1/blobs")
            self.assertEqual(upload["authorization"], f"Bearer {srv.token}")
            self.assertEqual(upload["content_type"], "image/png")
            self.assertEqual(upload["body"], self.PNG)

            self.assertEqual(await client.upload_image(self.JPEG), "blob_2")
            self.assertEqual(srv.uploads[1]["content_type"], "image/jpeg")
            self.assertEqual(await client.upload_image(self.WEBP), "blob_3")
            self.assertEqual(srv.uploads[2]["content_type"], "image/webp")
            self.assertEqual(
                await client.upload_image(self.PNG, "image/png"), "blob_4"
            )

    @async_test()
    async def test_upload_image_rejects_bad_type_size_and_missing_file(self) -> None:
        with FakeBlobServer() as srv, tempfile.TemporaryDirectory() as tmp:
            client = self._client(srv)
            for bad in (b"", b"not an image", b"GIF89a...."):
                with self.assertRaises(ValueError):
                    await client.upload_image(bad)
            with self.assertRaises(ValueError):
                await client.upload_image(self.PNG, "image/jpeg")
            with self.assertRaises(ValueError):
                await client.upload_image(self.PNG, "image/gif")
            with self.assertRaises(ValueError):
                await client.upload_image(self.PNG + b"x" * MAX_IMAGE_BYTES)
            big_file = Path(tmp) / "big.png"
            with big_file.open("wb") as fh:
                fh.write(self.PNG)
                fh.truncate(MAX_IMAGE_BYTES + 1)
            with self.assertRaises(ValueError):
                await client.upload_image(big_file)
            with self.assertRaises(FileNotFoundError):
                await client.upload_image(Path(tmp) / "missing.png")
            self.assertEqual(srv.uploads, [])

    @async_test()
    async def test_upload_image_maps_http_errors_and_refuses_redirect(self) -> None:
        with FakeBlobServer() as srv, FakeBlobServer() as other:
            client = self._client(srv)
            cases = [
                (400, "invalid", "bad image"),
                (401, "unauthorized", "bad token"),
                (403, "forbidden", "lacks trigger"),
                (413, "invalid", "too large"),
                (429, "overloaded", "stored blob limit"),
                (500, "internal", "boom"),
            ]
            for status, code, message in cases:
                srv.error = (status, code, message)
                with self.assertRaises(WeftlineError) as cm:
                    await client.upload_image(self.PNG)
                self.assertEqual(cm.exception.code, code)
                self.assertEqual(cm.exception.message, message)

            srv.error = None
            srv.redirect_to = f"{other.url}/v1/blobs"
            with self.assertRaises(WeftlineError) as cm:
                await client.upload_image(self.PNG)
            self.assertIn("redirect", cm.exception.message.lower())
            self.assertEqual(other.uploads, [])

            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                dead_port = sock.getsockname()[1]
            dead = WeftlineClient(
                f"ws://127.0.0.1:{dead_port}/plugin/v1", srv.token, "test/0.1.0"
            )
            with self.assertRaises(ConnectionLost):
                await dead.upload_image(self.PNG)

    @async_test()
    async def test_upload_image_cancellation_aborts_in_flight_request(self) -> None:
        with FakeBlobServer() as srv:
            gate = threading.Event()
            srv.upload_gate = gate
            client = self._client(srv)
            task = asyncio.create_task(client.upload_image(self.PNG))
            await asyncio.wait_for(
                asyncio.to_thread(srv.upload_started.wait, 5), 10
            )
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(len(srv.uploads), 1)


class HookReadyTests(unittest.TestCase):
    @async_test()
    async def test_request_from_hook_waits_until_initialize_finishes(self) -> None:
        core = FakeCore(plugin="approval")
        core.init_gate = asyncio.Event()
        await core.start()
        hook_started = asyncio.Event()
        client: WeftlineClient | None = None

        async def on_hook(params: dict) -> dict:
            hook_started.set()
            assert client is not None
            await client.request("session.reset", {"session": "default"}, timeout=5)
            return {"action": "continue"}

        client = WeftlineClient(
            core.url,
            core.token,
            "approval/0.1.0",
            hooks=["tool.before"],
            on_hook=on_hook,
            initial_backoff=0.01,
            max_backoff=0.05,
        )
        task = asyncio.create_task(client.run())
        try:
            await asyncio.wait_for(core.handshake_queue.get(), 5)
            hook_task = asyncio.create_task(core.call_hook(HOOK_PARAMS))
            await asyncio.wait_for(hook_started.wait(), 5)
            self.assertEqual(core.resets, [])
            core.init_gate.set()
            answer = await asyncio.wait_for(hook_task, 5)
            self.assertEqual(answer, {"action": "continue"})
            self.assertEqual(core.resets, [{"session": "default"}])
            await asyncio.wait_for(client.wait_ready(), 5)
        finally:
            await stop_client(client, task)
            await core.stop()


class ClientTests(unittest.TestCase):
    @async_test()
    async def test_handshake_deltas_completed_and_ack(self) -> None:
        core = FakeCore(plugin="cli")
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            subscription = await asyncio.wait_for(core.subscribe_queue.get(), 5)
            self.assertEqual(subscription["name"], SUBSCRIPTION)
            self.assertEqual(core.handshakes[0]["versions"], [1])
            self.assertEqual(core.handshakes[0]["hooks"], [])
            self.assertEqual(client.plugin, "cli")
            await core.send_event(
                "message.delta",
                {"message_id": "m1", "turn": 1, "text": "Hel"},
                with_cursor=False,
            )
            await core.send_event(
                "message.delta",
                {"message_id": "m1", "turn": 1, "text": "lo"},
                with_cursor=False,
            )
            await core.send_event(
                "message.completed", {"message_id": "m1", "turn": 1, "text": "Hello"}
            )
            name, cursor = await asyncio.wait_for(core.ack_queue.get(), 5)
            self.assertEqual((name, cursor), (SUBSCRIPTION, 1))
            self.assertEqual(out.getvalue(), "Hello\n")
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_missing_deltas_use_completed_and_escape_controls(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            await core.send_event(
                "message.completed",
                {"message_id": "m1", "turn": 1, "text": "Hello\x1b[2J"},
            )
            await asyncio.wait_for(core.ack_queue.get(), 5)
            self.assertEqual(out.getvalue(), "Hello\\x1b[2J\n")
            self.assertNotIn("\x1b", out.getvalue())
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_other_sessions_and_a_restarted_answer(self) -> None:
        chat = Chat(None, "assistant", "default", out=(out := io.StringIO()))

        async def event(kind, session="cli/default", cursor=None, **data) -> None:
            event = {"type": kind, "session": session, "run_id": "r", "data": data}
            if cursor is not None:
                event["cursor"] = cursor
            await chat.on_event(event)

        await event("run.started", cursor=1)
        await event("message.delta", "cli/other", message_id="x", text="secret")
        await event("message.completed", "cli/other", 2, message_id="x", text="secret")
        await event("message.delta", message_id="m1", text="Hel")
        # Core was restarted: the model is asked again, under a new message id.
        await event("message.delta", message_id="m2", text="Hello")
        await event("message.completed", cursor=3, message_id="m2", text="Hello!")
        self.assertEqual(out.getvalue(), "Hel\nHello!\n")

    @async_test()
    async def test_duplicate_events_are_printed_once(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            event = await core.send_event(
                "message.completed", {"message_id": "m1", "turn": 1, "text": "Hello"}
            )
            await asyncio.wait_for(core.ack_queue.get(), 5)
            await core.resend_event(event)
            name, cursor = await asyncio.wait_for(core.ack_queue.get(), 5)
            self.assertEqual((name, cursor), (SUBSCRIPTION, 1))
            self.assertEqual(out.getvalue(), "Hello\n")
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_disconnect_resumes_from_last_ack(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            await core.send_event(
                "message.completed", {"message_id": "m1", "turn": 1, "text": "one"}
            )
            await asyncio.wait_for(core.ack_queue.get(), 5)
            await core.close_latest()
            await core.send_event(
                "message.completed", {"message_id": "m2", "turn": 1, "text": "two"}
            )
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            name, cursor = await asyncio.wait_for(core.ack_queue.get(), 5)
            self.assertEqual((name, cursor), (SUBSCRIPTION, 2))
            self.assertEqual(out.getvalue(), "one\ntwo\n")
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_lost_run_start_reply_resends_same_request_id(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            core.drop_run_start_reply = True
            send = chat.submit("hello")
            first = await asyncio.wait_for(core.run_start_queue.get(), 5)
            second = await asyncio.wait_for(core.run_start_queue.get(), 10)
            self.assertEqual(first, second)
            self.assertEqual(first["request_id"], second["request_id"])
            self.assertIsNotNone(send)
            await asyncio.wait_for(send, 5)
            self.assertEqual(len(core.runs), 1)
            self.assertIn("[resent]", out.getvalue())
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_tool_lines_and_final_text_are_not_duplicated(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            await core.send_event(
                "tool.started",
                {
                    "call_id": "c1",
                    "turn": 1,
                    "tool": "demo.lookup",
                    "arguments": {"service": "api", "note": "a\nb"},
                },
            )
            await core.send_event(
                "tool.completed",
                {
                    "call_id": "c1",
                    "turn": 1,
                    "tool": "demo.deploy",
                    "outcome": "ok",
                    "text": "line1\nline2",
                },
            )
            await core.send_event(
                "message.delta",
                {"message_id": "m1", "turn": 1, "text": "Done"},
                with_cursor=False,
            )
            await core.send_event(
                "message.completed", {"message_id": "m1", "turn": 1, "text": "Done"}
            )
            await core.send_event("run.completed", {"text": "Done"})
            last = None
            for _ in range(4):
                last = await asyncio.wait_for(core.ack_queue.get(), 5)
            self.assertEqual(last, (SUBSCRIPTION, 4))
            rendered = out.getvalue()
            self.assertIn("[tool] demo.lookup", rendered)
            self.assertIn("a\\nb", rendered)
            self.assertIn("[tool] demo.deploy ok: line1\\nline2", rendered)
            self.assertEqual(rendered.count("Done"), 1)
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_quit_command_leaves_the_repl(self) -> None:
        out = io.StringIO()
        chat = Chat(None, "assistant", "default", out=out)
        lines = ["hello", "/quit"]

        async def readline() -> str | None:
            await asyncio.sleep(0)
            return lines.pop(0) if lines else None

        await asyncio.wait_for(chat.repl(readline), 5)
        self.assertTrue(chat.quit.is_set())
        self.assertEqual(out.getvalue().count("> "), 1)

    @async_test()
    async def test_waiting_and_failure_lines(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            await core.send_event(
                "run.suspended",
                {"hook_id": "hook_1", "expires_at": "2026-12-12T05:00:00Z"},
            )
            await core.send_event(
                "run.failed", {"code": "max_turns", "message": "too many turns"}
            )
            for _ in range(2):
                await asyncio.wait_for(core.ack_queue.get(), 5)
            rendered = out.getvalue()
            self.assertIn("[waiting for approval]", rendered)
            self.assertIn("[failed] max_turns: too many turns", rendered)
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_session_reset_reports_busy(self) -> None:
        core = FakeCore()
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        try:
            await asyncio.wait_for(core.subscribe_queue.get(), 5)
            await chat.reset()
            self.assertEqual(
                await asyncio.wait_for(core.reset_queue.get(), 5),
                {"session": "default"},
            )
            self.assertIn("[session reset]", out.getvalue())
            core.reset_error = "busy"
            await chat.reset()
            await asyncio.wait_for(core.reset_queue.get(), 5)
            self.assertIn("busy", out.getvalue())
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_hook_is_answered_before_initialize_reply(self) -> None:
        core = FakeCore(plugin="approval")
        core.init_gate = asyncio.Event()
        await core.start()
        client = WeftlineClient(
            core.url,
            core.token,
            "approval/0.1.0",
            hooks=["tool.before"],
            on_hook=lambda params: asyncio.sleep(0, result={"action": "continue"}),
            initial_backoff=0.01,
            max_backoff=0.05,
        )
        task = asyncio.create_task(client.run())
        try:
            await asyncio.wait_for(core.handshake_queue.get(), 5)
            answer = await core.call_hook(HOOK_PARAMS)
            self.assertEqual(answer, {"action": "continue"})
            self.assertFalse(client.connected)
            core.init_gate.set()
            await asyncio.wait_for(client.wait_ready(), 5)
        finally:
            await stop_client(client, task)
            await core.stop()

    @async_test()
    async def test_wrong_token_is_fatal(self) -> None:
        core = FakeCore(token="secret")
        await core.start()
        client = WeftlineClient(
            core.url,
            "wrong",
            "cli/0.1.0",
            initial_backoff=0.01,
            max_backoff=0.05,
        )
        task = asyncio.create_task(client.run())
        try:
            with self.assertRaises(FatalError) as caught:
                await asyncio.wait_for(task, 5)
            self.assertIn("401", str(caught.exception))
        finally:
            await client.close()
            await core.stop()

    @async_test()
    async def test_missing_permission_is_fatal(self) -> None:
        core = FakeCore(token="secret")
        core.reject_initialize = "forbidden"
        await core.start()
        client = WeftlineClient(
            core.url, "secret", "cli/0.1.0", initial_backoff=0.01, max_backoff=0.05
        )
        task = asyncio.create_task(client.run())
        try:
            with self.assertRaises(FatalError) as caught:
                await asyncio.wait_for(task, 5)
            self.assertIn("forbidden", str(caught.exception))
        finally:
            await client.close()
            await core.stop()


class SteerTests(unittest.TestCase):
    async def _connected(
        self, core: FakeCore
    ) -> tuple[Chat, WeftlineClient, io.StringIO, asyncio.Task]:
        await core.start()
        chat, client, out = make_chat(core)
        await client.subscribe(SUBSCRIPTION, FILTER)
        task = await start_client(core, client)
        await asyncio.wait_for(core.subscribe_queue.get(), 5)
        return chat, client, out, task

    async def _stop(
        self, chat: Chat, client: WeftlineClient, task: asyncio.Task, core: FakeCore
    ) -> None:
        await chat.stop()
        await stop_client(client, task)
        await core.stop()

    async def _ack(self, core: FakeCore) -> tuple[str, int]:
        return await asyncio.wait_for(core.ack_queue.get(), 5)

    async def _event(
        self, core: FakeCore, kind: str, data: dict, **kwargs: Any
    ) -> None:
        await core.send_event(kind, data, **kwargs)
        await self._ack(core)

    @async_test()
    async def test_steered_true_keeps_one_run_and_event_prints_once(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            first = chat.submit("first")
            first_req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(first, 5)
            self.assertEqual(first_req["when_busy"], "steer")
            self.assertEqual(chat.open_runs, ["run_1"])

            core.steer_run_id = "run_1"
            second = chat.submit("second")
            second_req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(second, 5)
            self.assertEqual(second_req["when_busy"], "steer")
            self.assertEqual(chat.open_runs, ["run_1"])
            self.assertNotIn("[steered]", out.getvalue())

            await self._event(
                core,
                "run.steered",
                {"request_id": second_req["request_id"], "turn": 2},
                run_id="run_1",
            )
            line = "[steered] added to the running answer"
            self.assertEqual(out.getvalue().count(line), 1)

            # A replay of the same cursor must not print the line twice.
            await core.resend_event(core.events[-1]["params"])
            await self._ack(core)
            self.assertEqual(out.getvalue().count(line), 1)

            await chat.interrupt()
            cancel = await asyncio.wait_for(core.cancel_queue.get(), 5)
            self.assertEqual(cancel["run_id"], "run_1")
            await self._ack(core)
            self.assertEqual(len(core.cancels), 1)
            self.assertEqual(chat.open_runs, [])
            self.assertEqual(out.getvalue().count("> "), 1)
            self.assertTrue(out.getvalue().endswith("> "))
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_steered_false_queues_new_run_without_steered_line(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            first = chat.submit("first")
            await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(first, 5)
            self.assertEqual(chat.open_runs, ["run_1"])

            second = chat.submit("second")
            second_req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(second, 5)
            self.assertEqual(second_req["when_busy"], "steer")
            self.assertEqual(chat.open_runs, ["run_1", "run_2"])
            self.assertNotIn("[steered]", out.getvalue())

            await self._event(core, "run.completed", {}, run_id="run_1")
            self.assertEqual(chat.open_runs, ["run_2"])
            self.assertNotIn("> ", out.getvalue())
            await self._event(core, "run.completed", {}, run_id="run_2")
            self.assertEqual(chat.open_runs, [])
            self.assertEqual(out.getvalue().count("> "), 1)
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_terminal_before_steered_reply_restores_prompt_once(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            first = chat.submit("first")
            await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(first, 5)
            self.assertEqual(chat.open_runs, ["run_1"])

            core.steer_run_id = "run_1"
            gate = asyncio.Event()
            core.run_start_gate = gate
            second = chat.submit("follow")
            second_req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await self._event(core, "run.completed", {}, run_id="run_1")
            self.assertEqual(chat.open_runs, [])
            self.assertIn("run_1", chat.finished_runs)
            self.assertEqual(out.getvalue().count("> "), 0)

            gate.set()
            await asyncio.wait_for(second, 5)
            self.assertEqual(second_req["when_busy"], "steer")
            self.assertEqual(chat.open_runs, [])
            self.assertEqual(out.getvalue().count("> "), 1)
            self.assertTrue(out.getvalue().endswith("> "))
            self.assertEqual(core.cancels, [])
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_steered_retry_after_reconnect_reuses_request(self) -> None:
        core = FakeCore()
        core.steer_run_id = "run_active"
        core.drop_run_start_reply = True
        chat, client, out, task = await self._connected(core)
        try:
            send = chat.submit("please join")
            first = await asyncio.wait_for(core.run_start_queue.get(), 5)
            second = await asyncio.wait_for(core.run_start_queue.get(), 10)
            await asyncio.wait_for(send, 10)
            self.assertEqual(first["when_busy"], "steer")
            self.assertEqual(first, second)
            self.assertEqual(len(core.run_starts), 2)
            self.assertIn("[resent]", out.getvalue())
            self.assertNotIn("[steered]", out.getvalue())
            self.assertEqual(chat.open_runs, ["run_active"])

            await self._event(
                core,
                "run.steered",
                {"request_id": first["request_id"], "turn": 2},
                run_id="run_active",
            )
            await self._event(core, "run.completed", {}, run_id="run_active")
            self.assertEqual(
                out.getvalue().count("[steered] added to the running answer"), 1
            )
            self.assertEqual(out.getvalue().count("> "), 1)
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_ctrl_c_pending_steer_does_not_cancel_active_run(self) -> None:
        core = FakeCore()
        core.steer_run_id = "run_active"
        chat, client, out, task = await self._connected(core)
        try:
            gate = asyncio.Event()
            core.run_start_gate = gate
            send = chat.submit("unconfirmed")
            req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await chat.interrupt()
            self.assertIn("[cancel requested]", out.getvalue())
            assert send is not None
            gate.set()
            await asyncio.wait_for(send, 5)
            self.assertEqual(core.cancels, [])
            self.assertEqual(chat.open_runs, ["run_active"])
            self.assertNotIn("[cancelling]", out.getvalue())

            await self._event(
                core,
                "run.steered",
                {"request_id": req["request_id"], "turn": 2},
                run_id="run_active",
            )
            self.assertEqual(
                out.getvalue().count("[steered] added to the running answer"), 1
            )
            await self._event(core, "run.completed", {}, run_id="run_active")
            self.assertEqual(chat.open_runs, [])
            self.assertEqual(out.getvalue().count("> "), 1)
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_ctrl_c_pending_new_run_still_cancels_it(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            gate = asyncio.Event()
            core.run_start_gate = gate
            send = chat.submit("hello")
            req = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await chat.interrupt()
            self.assertIn("[cancel requested]", out.getvalue())
            gate.set()
            await asyncio.wait_for(send, 5)
            cancel = await asyncio.wait_for(core.cancel_queue.get(), 5)
            self.assertEqual(
                cancel["run_id"], core.runs[req["request_id"]]["run_id"]
            )
            self.assertEqual(len(core.cancels), 1)
            await self._ack(core)
            self.assertEqual(chat.open_runs, [])
            self.assertIn("[cancelling]", out.getvalue())
            self.assertIn("[cancelled]", out.getvalue())
            self.assertEqual(out.getvalue().count("> "), 1)
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_ctrl_c_open_run_with_pending_steer_cancels_once(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            first = chat.submit("first")
            await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(first, 5)
            self.assertEqual(chat.open_runs, ["run_1"])

            core.steer_run_id = "run_1"
            gate = asyncio.Event()
            core.run_start_gate = gate
            second = chat.submit("more")
            await asyncio.wait_for(core.run_start_queue.get(), 5)
            await chat.interrupt()
            cancel = await asyncio.wait_for(core.cancel_queue.get(), 5)
            self.assertEqual(cancel["run_id"], "run_1")
            await self._ack(core)
            self.assertEqual(len(core.cancels), 1)
            self.assertEqual(chat.open_runs, [])

            gate.set()
            await asyncio.wait_for(second, 5)
            self.assertEqual(len(core.cancels), 1)
            self.assertEqual(chat.open_runs, [])
            self.assertEqual(out.getvalue().count("> "), 1)
        finally:
            await self._stop(chat, client, task, core)

    @async_test()
    async def test_steered_run_multiple_answers_tools_and_prompt(self) -> None:
        core = FakeCore()
        chat, client, out, task = await self._connected(core)
        try:
            first = chat.submit("first")
            await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(first, 5)
            self.assertEqual(chat.open_runs, ["run_1"])

            core.steer_run_id = "run_1"
            second = chat.submit("second")
            req2 = await asyncio.wait_for(core.run_start_queue.get(), 5)
            await asyncio.wait_for(second, 5)
            self.assertEqual(chat.open_runs, ["run_1"])

            await self._event(
                core,
                "tool.started",
                {
                    "call_id": "c1",
                    "turn": 1,
                    "tool": "demo.lookup",
                    "arguments": {"service": "api"},
                },
                run_id="run_1",
            )
            await self._event(
                core,
                "tool.completed",
                {
                    "call_id": "c1",
                    "turn": 1,
                    "tool": "demo.lookup",
                    "outcome": "ok",
                    "text": "line1\nline2",
                },
                run_id="run_1",
            )
            await core.send_event(
                "message.delta",
                {"message_id": "m1", "turn": 1, "text": "First"},
                run_id="run_1",
                with_cursor=False,
            )
            await self._event(
                core,
                "message.completed",
                {"message_id": "m1", "turn": 1, "text": "First answer"},
                run_id="run_1",
            )
            await self._event(
                core,
                "run.steered",
                {"request_id": req2["request_id"], "turn": 2},
                run_id="run_1",
            )
            await core.send_event(
                "message.delta",
                {"message_id": "m2", "turn": 2, "text": "Second"},
                run_id="run_1",
                with_cursor=False,
            )
            await self._event(
                core,
                "message.completed",
                {"message_id": "m2", "turn": 2, "text": "Second answer"},
                run_id="run_1",
            )
            await self._event(
                core, "run.completed", {"text": "Second answer"}, run_id="run_1"
            )

            rendered = out.getvalue()
            self.assertIn("[tool] demo.lookup", rendered)
            self.assertIn('{"service": "api"}', rendered)
            self.assertIn("[tool] demo.lookup ok: line1\\nline2", rendered)
            self.assertEqual(rendered.count("First answer"), 1)
            self.assertEqual(rendered.count("Second answer"), 1)
            self.assertEqual(
                rendered.count("[steered] added to the running answer"), 1
            )
            self.assertEqual(rendered.count("> "), 1)
            self.assertTrue(rendered.endswith("> "))
            self.assertEqual(chat.open_runs, [])
            self.assertIn("run_1", chat.finished_runs)
        finally:
            await self._stop(chat, client, task, core)


class RealCoreSteerTests(unittest.TestCase):
    @async_test(60)
    async def test_cli_steer_with_real_core_and_fake_llm(self) -> None:
        tests_dir = str(Path(__file__).resolve().parent)
        if tests_dir not in sys.path:
            sys.path.insert(0, tests_dir)
        from test_compact import (
            CLI_TOKEN,
            COMPACT_TOKEN,
            CoreProcess,
            FakeLlm,
            find_core_binary,
        )

        core_bin = find_core_binary()
        if core_bin is None:
            self.skipTest("weftline binary not found")

        first_started = asyncio.Event()
        release_first = asyncio.Event()

        async def handle(req: dict[str, Any]) -> dict[str, Any]:
            if len(llm.requests) == 1:
                first_started.set()
                await release_first.wait()
                return {"type": "text", "text": "FIRST-ANSWER"}
            return {"type": "text", "text": "SECOND-ANSWER"}

        llm = FakeLlm(handle)
        await llm.start()
        hook_client: WeftlineClient | None = None
        hook_task: asyncio.Task | None = None
        client: WeftlineClient | None = None
        client_task: asyncio.Task | None = None
        out = io.StringIO()
        chat = Chat(None, "assistant", "default", out=out)
        try:
            with tempfile.TemporaryDirectory(prefix="weftline-cli-steer-") as tmp:
                core = CoreProcess(
                    core_bin,
                    Path(tmp),
                    llm_base_url=llm.base_url,
                    hook_timeout="5s",
                )
                try:
                    await core.start()
                    hook_client = WeftlineClient(
                        core.ws_url,
                        COMPACT_TOKEN,
                        "dummy-hook/0.1.0",
                        hooks=["model.before"],
                        on_hook=lambda params: asyncio.sleep(
                            0, result={"action": "continue"}
                        ),
                        initial_backoff=0.01,
                        max_backoff=0.05,
                    )
                    hook_task = asyncio.create_task(hook_client.run())
                    await asyncio.wait_for(hook_client.wait_ready(), 10)

                    client = WeftlineClient(
                        core.ws_url,
                        CLI_TOKEN,
                        "cli/0.1.0",
                        on_event=chat.on_event,
                        initial_backoff=0.01,
                        max_backoff=0.05,
                    )
                    chat.client = client
                    await client.subscribe(chat.subscription, FILTER)
                    client_task = asyncio.create_task(client.run())
                    await asyncio.wait_for(client.wait_ready(), 10)

                    first = chat.submit("first message")
                    assert first is not None
                    await asyncio.wait_for(first, 10)
                    await asyncio.wait_for(first_started.wait(), 10)
                    self.assertEqual(len(chat.open_runs), 1)
                    run_id = chat.open_runs[0]
                    self.assertNotIn("[steered]", out.getvalue())

                    second = chat.submit("second message")
                    assert second is not None
                    await asyncio.wait_for(second, 10)
                    self.assertEqual(chat.open_runs, [run_id])
                    self.assertNotIn("[steered]", out.getvalue())

                    release_first.set()

                    async def finished() -> None:
                        while (
                            chat.open_runs
                            or "SECOND-ANSWER" not in out.getvalue()
                            or not out.getvalue().endswith("> ")
                        ):
                            await asyncio.sleep(0.01)

                    await asyncio.wait_for(finished(), 20)
                    rendered = out.getvalue()
                    self.assertEqual(len(llm.requests), 2)
                    self.assertEqual(
                        rendered.count("[steered] added to the running answer"), 1
                    )
                    self.assertEqual(rendered.count("FIRST-ANSWER"), 1)
                    self.assertEqual(rendered.count("SECOND-ANSWER"), 1)
                    self.assertEqual(rendered.count("> "), 1)
                    self.assertTrue(rendered.endswith("> "))
                    second_messages = llm.requests[1].get("messages", [])
                    self.assertTrue(
                        any(
                            m.get("role") == "user"
                            and "second message" in str(m.get("content", ""))
                            for m in second_messages
                        )
                    )
                    self.assertTrue(
                        any(
                            m.get("role") == "assistant"
                            and "FIRST-ANSWER" in str(m.get("content", ""))
                            for m in second_messages
                        )
                    )
                finally:
                    await chat.stop()
                    if client is not None and client_task is not None:
                        await stop_client(client, client_task)
                    if hook_client is not None and hook_task is not None:
                        await hook_client.close()
                        with contextlib.suppress(
                            FatalError,
                            ConnectionLost,
                            asyncio.CancelledError,
                            TimeoutError,
                        ):
                            await asyncio.wait_for(hook_task, 5)
                    await core.stop()
        finally:
            await llm.stop()


class RealCoreImageTests(unittest.TestCase):
    @async_test(60)
    async def test_cli_image_reaches_model_after_text_with_vision(self) -> None:
        tests_dir = str(Path(__file__).resolve().parent)
        if tests_dir not in sys.path:
            sys.path.insert(0, tests_dir)
        from test_compact import (
            CLI_TOKEN,
            COMPACT_TOKEN,
            CoreProcess,
            FakeLlm,
            find_core_binary,
        )

        core_bin = find_core_binary()
        if core_bin is None:
            self.skipTest("weftline binary not found")

        payload = b"\x89PNG\r\n\x1a\n" + b"SECRET-REAL-CORE-IMAGE"
        llm = FakeLlm(lambda req: {"type": "text", "text": "I see the image."})
        await llm.start()
        hook_client: WeftlineClient | None = None
        hook_task: asyncio.Task | None = None
        client: WeftlineClient | None = None
        client_task: asyncio.Task | None = None
        repl_task: asyncio.Task | None = None
        q: asyncio.Queue[str | None] = asyncio.Queue()
        out = io.StringIO()
        chat = Chat(None, "assistant", "default", out=out)
        try:
            with tempfile.TemporaryDirectory(prefix="weftline-cli-image-") as tmp:
                core_dir = Path(tmp)
                core = CoreProcess(
                    core_bin,
                    core_dir,
                    llm_base_url=llm.base_url,
                    hook_timeout="5s",
                )
                config = core.config_path.read_text(encoding="utf-8").replace(
                    '    model: "main-model"\n',
                    '    model: "main-model"\n    vision: true\n',
                    1,
                )
                core.config_path.write_text(config, encoding="utf-8")
                image_path = core_dir / "my image.png"
                image_path.write_bytes(payload)
                try:
                    await core.start()
                    hook_client = WeftlineClient(
                        core.ws_url,
                        COMPACT_TOKEN,
                        "dummy-hook/0.1.0",
                        hooks=["model.before"],
                        on_hook=lambda params: asyncio.sleep(
                            0, result={"action": "continue"}
                        ),
                        initial_backoff=0.01,
                        max_backoff=0.05,
                    )
                    hook_task = asyncio.create_task(hook_client.run())
                    await asyncio.wait_for(hook_client.wait_ready(), 10)

                    client = WeftlineClient(
                        core.ws_url,
                        CLI_TOKEN,
                        "cli/0.1.0",
                        on_event=chat.on_event,
                        initial_backoff=0.01,
                        max_backoff=0.05,
                    )
                    chat.client = client
                    await client.subscribe(chat.subscription, FILTER)
                    client_task = asyncio.create_task(client.run())
                    await asyncio.wait_for(client.wait_ready(), 10)

                    await q.put(f'/image "{image_path}"')
                    await q.put("what is in this image?")
                    repl_task = asyncio.create_task(chat.repl(q.get))

                    async def finished() -> None:
                        while (
                            "I see the image." not in out.getvalue()
                            or not chat.finished_runs
                            or not out.getvalue().endswith("> ")
                        ):
                            await asyncio.sleep(0.01)

                    await asyncio.wait_for(finished(), 30)
                    await q.put("/quit")
                    await asyncio.wait_for(repl_task, 10)

                    rendered = out.getvalue()
                    self.assertIn("[image] my image.png (", rendered)
                    self.assertEqual(rendered.count("I see the image."), 1)
                    self.assertNotIn("SECRET-REAL-CORE-IMAGE", rendered)
                    self.assertEqual(len(llm.requests), 1)
                    messages = llm.requests[0].get("messages", [])
                    user_parts = None
                    for message in messages:
                        if message.get("role") == "user" and isinstance(
                            message.get("content"), list
                        ):
                            user_parts = message["content"]
                    self.assertIsNotNone(user_parts)
                    assert user_parts is not None
                    text_index = next(
                        i
                        for i, part in enumerate(user_parts)
                        if part.get("type") == "text"
                        and part.get("text") == "what is in this image?"
                    )
                    image_index = next(
                        i
                        for i, part in enumerate(user_parts)
                        if part.get("type") == "image_url"
                    )
                    self.assertLess(text_index, image_index)
                    image_url = user_parts[image_index]["image_url"]["url"]
                    self.assertTrue(image_url.startswith("data:image/png;base64,"))
                    self.assertEqual(
                        base64.b64decode(image_url.split(",", 1)[1]), payload
                    )
                finally:
                    if repl_task is not None and not repl_task.done():
                        repl_task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                            await asyncio.wait_for(repl_task, 5)
                    await chat.stop()
                    if client is not None and client_task is not None:
                        await stop_client(client, client_task)
                    if hook_client is not None and hook_task is not None:
                        await hook_client.close()
                        with contextlib.suppress(
                            FatalError,
                            ConnectionLost,
                            asyncio.CancelledError,
                            TimeoutError,
                        ):
                            await asyncio.wait_for(hook_task, 5)
                    await core.stop()
        finally:
            await llm.stop()


class ApprovalTests(unittest.TestCase):
    async def make_approval(
        self, core: FakeCore, state: Path, lines: asyncio.Queue, out: io.StringIO
    ) -> tuple[Approval, WeftlineClient, asyncio.Task]:
        async def readline() -> str | None:
            return await lines.get()

        approval = Approval(None, state, readline=readline, out=out)
        client = WeftlineClient(
            core.url,
            core.token,
            "approval/0.1.0",
            hooks=["tool.before"],
            on_hook=approval.on_hook,
            on_ready=approval.on_ready,
            initial_backoff=0.01,
            max_backoff=0.05,
        )
        approval.client = client
        approval.start()
        task = await start_client(core, client)
        return approval, client, task

    @async_test()
    async def test_same_hook_id_is_answered_but_asked_once(self) -> None:
        core = FakeCore(plugin="approval")
        await core.start()
        lines: asyncio.Queue = asyncio.Queue()
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            approval, client, task = await self.make_approval(core, state, lines, out)
            try:
                first = await core.call_hook(HOOK_PARAMS)
                self.assertEqual(first["action"], "suspend")
                payload = json.loads(state.read_text(encoding="utf-8"))
                self.assertEqual(payload["requests"]["hook_77"]["status"], "open")
                await asyncio.wait_for(approval.prompted.wait(), 5)
                second = await core.call_hook(HOOK_PARAMS)
                self.assertEqual(second["action"], "suspend")
                self.assertEqual(out.getvalue().count("Approve?"), 1)
                self.assertIn("demo.deploy", out.getvalue())
                self.assertIn("arguments:", out.getvalue())
                self.assertIn("bound:", out.getvalue())
                lines.put_nowait("y")
                resolved = await asyncio.wait_for(core.resolve_queue.get(), 5)
                self.assertEqual(resolved["hook_id"], HOOK_PARAMS["hook_id"])
                self.assertEqual(resolved["action"], "continue")
                third = await core.call_hook(HOOK_PARAMS)
                self.assertEqual(third, {"action": "continue"})
                self.assertEqual(out.getvalue().count("Approve?"), 1)
            finally:
                await approval.stop()
                await stop_client(client, task)
                await core.stop()

    @async_test()
    async def test_restart_shows_an_open_request_again(self) -> None:
        core1 = FakeCore(plugin="approval")
        await core1.start()
        lines: asyncio.Queue = asyncio.Queue()
        out1 = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            approval1, client1, task1 = await self.make_approval(
                core1, state, lines, out1
            )
            try:
                first = await core1.call_hook(HOOK_PARAMS)
                self.assertEqual(first["action"], "suspend")
                await asyncio.wait_for(approval1.prompted.wait(), 5)
            finally:
                await approval1.stop()
                await stop_client(client1, task1)
                await core1.stop()

            core2 = FakeCore(plugin="approval")
            await core2.start()
            lines2: asyncio.Queue = asyncio.Queue()
            out2 = io.StringIO()
            approval2, client2, task2 = await self.make_approval(
                core2, state, lines2, out2
            )
            try:
                await asyncio.wait_for(approval2.prompted.wait(), 5)
                self.assertIn("demo.deploy", out2.getvalue())
                again = await core2.call_hook(HOOK_PARAMS)
                self.assertEqual(again["action"], "suspend")
                self.assertEqual(out2.getvalue().count("Approve?"), 1)
                lines2.put_nowait("y")
                resolved = await asyncio.wait_for(core2.resolve_queue.get(), 5)
                self.assertEqual(resolved["action"], "continue")
            finally:
                await approval2.stop()
                await stop_client(client2, task2)
                await core2.stop()

    @async_test()
    async def test_already_resolved_is_shown_and_dropped(self) -> None:
        core = FakeCore(plugin="approval")
        core.resolve_error = "already_resolved"
        await core.start()
        lines: asyncio.Queue = asyncio.Queue()
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            approval, client, task = await self.make_approval(core, state, lines, out)
            try:
                await core.call_hook(HOOK_PARAMS)
                await asyncio.wait_for(approval.prompted.wait(), 5)
                lines.put_nowait("y")
                await asyncio.wait_for(core.resolve_queue.get(), 5)
                await asyncio.wait_for(approval.dropped.wait(), 5)
                self.assertIn("already_resolved", out.getvalue())
                payload = json.loads(state.read_text(encoding="utf-8"))
                self.assertEqual(payload["requests"], {})
            finally:
                await approval.stop()
                await stop_client(client, task)
                await core.stop()

    @async_test()
    async def test_expired_request_is_shown_and_dropped(self) -> None:
        core = FakeCore(plugin="approval")
        await core.start()
        lines: asyncio.Queue = asyncio.Queue()
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            state.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "requests": {
                            "hook_old": {
                                "params": HOOK_PARAMS,
                                "expires_at": "2000-01-01T00:00:00Z",
                                "status": "open",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            approval, client, task = await self.make_approval(core, state, lines, out)
            try:
                await asyncio.wait_for(approval.dropped.wait(), 5)
                self.assertIn("expired", out.getvalue())
                self.assertEqual(core.resolves, [])
                payload = json.loads(state.read_text(encoding="utf-8"))
                self.assertEqual(payload["requests"], {})
            finally:
                await approval.stop()
                await stop_client(client, task)
                await core.stop()

    @async_test()
    async def test_input_typed_before_the_prompt_does_not_approve(self) -> None:
        read_fd, write_fd = os.pipe()
        with tempfile.TemporaryDirectory() as tmp, os.fdopen(read_fd) as stdin:
            reader = approval_module.LineReader(asyncio.get_running_loop(), stdin)
            approval = Approval(
                None,
                Path(tmp) / "state.json",
                readline=reader.readline,
                discard=reader.discard,
                out=io.StringIO(),
            )
            approval.start()
            try:
                os.write(write_fd, b"y\n")
                while reader.lines.empty():
                    await asyncio.sleep(0.01)
                await approval.on_hook(HOOK_PARAMS)
                await asyncio.wait_for(approval.prompted.wait(), 5)
                record = approval.records[HOOK_PARAMS["hook_id"]]
                self.assertEqual(record["status"], "open")
                os.write(write_fd, b"n\n")
                while record["status"] == "open":
                    await asyncio.sleep(0.01)
                self.assertEqual(record["action"], "block")
            finally:
                os.close(write_fd)
                await approval.stop()
                reader.close()

    @async_test()
    async def test_half_a_line_typed_before_the_prompt_does_not_approve(self) -> None:
        for terminal in (False, True):
            with self.subTest(terminal=terminal):
                await self.half_a_line(
                    *(pty.openpty()[::-1] if terminal else os.pipe())
                )

    async def half_a_line(self, read_fd: int, write_fd: int) -> None:
        with tempfile.TemporaryDirectory() as tmp, os.fdopen(read_fd) as stdin:
            reader = approval_module.LineReader(asyncio.get_running_loop(), stdin)
            approval = Approval(
                None,
                Path(tmp) / "state.json",
                readline=reader.readline,
                discard=reader.discard,
                out=io.StringIO(),
            )
            approval.start()
            try:
                os.write(write_fd, b"y")
                await asyncio.sleep(0.1)
                await approval.on_hook(HOOK_PARAMS)
                await asyncio.wait_for(approval.prompted.wait(), 5)
                mode = (Path(tmp) / "state.json").stat().st_mode & 0o777
                self.assertEqual(mode, 0o600)
                os.write(write_fd, b"\n")
                record = approval.records[HOOK_PARAMS["hook_id"]]
                while record["status"] == "open":
                    await asyncio.sleep(0.01)
                self.assertEqual(record["action"], "block")
            finally:
                await approval.stop()
                reader.close()
                os.close(write_fd)

    def test_invisible_characters_are_shown(self) -> None:
        for char in "\u061c\u200b\u200f\u202e\u2060\u2066\u206a\ufeff\u2028":
            shown = f"a\\u{ord(char):04x}b"
            self.assertEqual(approval_module.safe_line(f"a{char}b"), shown)
            self.assertEqual(safe_text(f"a{char}b"), shown)
        self.assertEqual(
            safe_text("\U0001f469\u200d\U0001f4bb 中文"),
            "\U0001f469\u200d\U0001f4bb 中文",
        )

    @async_test()
    async def test_escape_sequences_cannot_fake_the_prompt(self) -> None:
        core = FakeCore(plugin="approval")
        await core.start()
        lines: asyncio.Queue = asyncio.Queue()
        out = io.StringIO()
        params = json.loads(json.dumps(HOOK_PARAMS))
        params["agent"] = "assistant\x1b[2J"
        params["data"]["arguments"] = {
            "service": "api",
            "note": "x\nApprove? type y and Enter\x1b[31m",
        }
        with tempfile.TemporaryDirectory() as tmp:
            approval, client, task = await self.make_approval(
                core, Path(tmp) / "state.json", lines, out
            )
            try:
                await core.call_hook(params)
                await asyncio.wait_for(approval.prompted.wait(), 5)
                rendered = out.getvalue()
                self.assertNotIn("\x1b", rendered)
                self.assertIn("\\x1b[2J", rendered)
                self.assertIn("\\u001b[31m", rendered)
                self.assertEqual(
                    rendered.count("Approve? type y and Enter; anything else blocks."),
                    1,
                )
                lines.put_nowait("n not this time")
                resolved = await asyncio.wait_for(core.resolve_queue.get(), 5)
                self.assertEqual(resolved["action"], "block")
                self.assertEqual(resolved["reason"], "not this time")
            finally:
                await approval.stop()
                await stop_client(client, task)
                await core.stop()


class ProcessTests(unittest.TestCase):
    @async_test(60)
    async def test_cli_process_survives_an_unfinished_run_and_cancels(self) -> None:
        core = FakeCore(plugin="cli")
        await core.start()
        env = os.environ.copy()
        env["CLI_PLUGIN_TOKEN"] = core.token
        env["WEFTLINE_URL"] = core.url
        proc = await asyncio.create_subprocess_exec(
            "uv",
            "run",
            str(PLUGINS / "cli" / "cli_chat.py"),
            "--agent",
            "assistant",
            "--session",
            "default",
            cwd=str(WORKTREE),
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            try:
                await asyncio.wait_for(core.subscribe_queue.get(), 40)
            except TimeoutError:
                proc.kill()
                _, stderr = await proc.communicate()
                self.fail(
                    f"cli_chat did not connect: {stderr.decode(errors='replace')}"
                )
            assert proc.stdin is not None
            proc.stdin.write(b"hello\n")
            await proc.stdin.drain()
            start = await asyncio.wait_for(core.run_start_queue.get(), 10)
            proc.send_signal(signal.SIGINT)
            cancel = await asyncio.wait_for(core.cancel_queue.get(), 10)
            self.assertEqual(cancel["run_id"], core.runs[start["request_id"]]["run_id"])
            await asyncio.wait_for(core.ack_queue.get(), 10)
            proc.send_signal(signal.SIGINT)
            await asyncio.wait_for(proc.wait(), 10)
            self.assertEqual(proc.returncode, 0)
            assert proc.stdout is not None and proc.stderr is not None
            stdout = (await proc.stdout.read()).decode(errors="replace")
            self.assertIn("[cancelled]", stdout)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
            await core.stop()

    @async_test(60)
    async def test_approval_process_prompts_and_resolves(self) -> None:
        core = FakeCore(plugin="approval")
        await core.start()
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "approval.json"
            env = os.environ.copy()
            env["APPROVAL_PLUGIN_TOKEN"] = core.token
            env["WEFTLINE_URL"] = core.url
            env["APPROVAL_STATE"] = str(state)
            proc = await asyncio.create_subprocess_exec(
                "uv",
                "run",
                str(PLUGINS / "approval" / "approval.py"),
                cwd=str(WORKTREE),
                env=env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                await asyncio.wait_for(core.handshake_queue.get(), 40)
                first = await core.call_hook(HOOK_PARAMS)
                self.assertEqual(first["action"], "suspend")
                stored = json.loads(state.read_text(encoding="utf-8"))
                self.assertEqual(stored["requests"]["hook_77"]["status"], "open")

                async def wait_for_prompt() -> None:
                    assert proc.stdout is not None
                    while True:
                        line = await proc.stdout.readline()
                        if not line:
                            raise RuntimeError("approval exited before prompting")
                        if b"Approve?" in line:
                            return

                await asyncio.wait_for(wait_for_prompt(), 10)
                assert proc.stdin is not None
                proc.stdin.write(b"y\n")
                await proc.stdin.drain()
                resolved = await asyncio.wait_for(core.resolve_queue.get(), 10)
                self.assertEqual(resolved["action"], "continue")

                async def wait_confirmed() -> None:
                    while True:
                        try:
                            payload = json.loads(state.read_text(encoding="utf-8"))
                            if payload["requests"]["hook_77"].get("confirmed"):
                                return
                        except (OSError, ValueError, KeyError):
                            pass
                        await asyncio.sleep(0.02)

                await asyncio.wait_for(wait_confirmed(), 10)
                proc.send_signal(signal.SIGINT)
                await asyncio.wait_for(proc.wait(), 10)
                self.assertEqual(proc.returncode, 0)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
                await core.stop()

    @async_test(60)
    async def test_demo_tools_with_a_real_mcp_client(self) -> None:
        from mcp import ClientSession
        from mcp.client.streamable_http import streamable_http_client

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = os.environ.copy()
        env["DEMO_PORT"] = str(port)
        proc = await asyncio.create_subprocess_exec(
            "uv",
            "run",
            str(PLUGINS / "demo_tools" / "demo_tools.py"),
            cwd=str(WORKTREE),
            env=env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        async def wait_for_marker() -> None:
            assert proc.stderr is not None
            while True:
                line = await proc.stderr.readline()
                if not line:
                    raise RuntimeError("demo_tools exited before listening")
                if b"demo tools:" in line:
                    return

        async def wait_for_port() -> None:
            while True:
                try:
                    _reader, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.close()
                    await writer.wait_closed()
                    return
                except OSError:
                    await asyncio.sleep(0.05)

        try:
            await asyncio.wait_for(wait_for_marker(), 40)
            await asyncio.wait_for(wait_for_port(), 20)
            url = f"http://127.0.0.1:{port}/mcp"

            async def exercise() -> None:
                async with (
                    streamable_http_client(url) as (read, write, _),
                    ClientSession(read, write) as session,
                ):
                    await session.initialize()
                    listed = await session.list_tools()
                    names = {tool.name for tool in listed.tools}
                    self.assertEqual(names, {"lookup", "deploy"})
                    lookup_tool = next(t for t in listed.tools if t.name == "lookup")
                    self.assertIsNotNone(lookup_tool.annotations)
                    self.assertTrue(lookup_tool.annotations.readOnlyHint)

                    first = await session.call_tool("lookup", {"service": "api"})
                    self.assertFalse(first.isError)
                    first_text = "\n".join(
                        item.text
                        for item in first.content
                        if getattr(item, "type", "") == "text"
                    )
                    self.assertIn('"state": "running"', first_text)

                    deploy1 = await session.call_tool(
                        "deploy", {"service": "api", "version": "v9"}
                    )
                    deploy2 = await session.call_tool(
                        "deploy", {"service": "api", "version": "v10"}
                    )
                    self.assertFalse(deploy1.isError)
                    self.assertFalse(deploy2.isError)
                    deployed = "\n".join(
                        item.text
                        for item in deploy2.content
                        if getattr(item, "type", "") == "text"
                    )
                    self.assertIn('"runs": 2', deployed)
                    self.assertIn('"version": "v10"', deployed)

                    after = await session.call_tool("lookup", {"service": "api"})
                    after_text = "\n".join(
                        item.text
                        for item in after.content
                        if getattr(item, "type", "") == "text"
                    )
                    self.assertIn('"version": "v10"', after_text)

            await asyncio.wait_for(exercise(), 30)
        finally:
            if proc.returncode is None:
                proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except TimeoutError:
                proc.kill()
                await proc.wait()
            assert proc.stdout is not None
            stdout = (await proc.stdout.read()).decode(errors="replace")
            self.assertIn("deploy #1", stdout)
            self.assertIn("deploy #2", stdout)


if __name__ == "__main__":
    sys.path.insert(0, str(PLUGINS / "tests"))
    sys.modules.setdefault("test_plugins", sys.modules[__name__])
    from test_cli_files import CliFilesTests, FileClientTests  # noqa: F401
    from test_context import ContextPluginTests  # noqa: F401
    from test_skills import SkillsServerTests  # noqa: F401

    unittest.main(verbosity=2)
