#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin", "websockets>=15,<18"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""Tests for weftline_files.py and CLI /upload & /download commands.

Run directly with:
    uv run plugins/tests/test_cli_files.py
or as part of:
    uv run plugins/tests/test_plugins.py
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import hashlib
import io
import json
import os
import secrets
import socket
import sys
import tempfile
import threading
import tracemalloc
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, quote, urlsplit

from weftline_files import (
    FileClient,
    FileHttpError,
    FileTransferError,
    format_size,
    sanitize_filename,
)
from weftline_plugin import WeftlineClient

PLUGINS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(PLUGINS / "cli"), str(PLUGINS / "tests")]

from cli_chat import Chat  # noqa: E402

_BASE32 = "abcdefghijklmnopqrstuvwxyz234567"


def _make_id() -> str:
    return "file_" + "".join(secrets.choice(_BASE32) for _ in range(26))


def _content_disposition(name: str) -> str:
    encoded = quote(name, safe="")
    fallback = "".join(
        ch if 0x20 <= ord(ch) <= 0x7E and ch not in '"\\;' else "_" for ch in name
    )
    return f"attachment; filename=\"{fallback or 'file'}\"; filename*=UTF-8''{encoded}"


class FakeFileServer:
    """Small threaded HTTP server implementing /files and fault modes."""

    def __init__(self, token: str = "files-secret") -> None:
        self.token = token
        self.files: dict[str, tuple[str, bytes]] = {}
        self.early_upload_status: tuple[int, str] | None = None
        self.redirect_to: str | None = None
        self.truncate_download_to: int | None = None
        self.raw_disposition: str | None = None
        self.upload_gate: threading.Event | None = None
        self.upload_started = threading.Event()
        self.download_gate: threading.Event | None = None
        self.download_started = threading.Event()
        self.stream_sink_only = False
        self.last_upload_hash = ""
        self.last_upload_size = 0
        self.requests: list[tuple[str, str, dict[str, str]]] = []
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

            def _check_auth(self) -> bool:
                auth = self.headers.get("Authorization", "")
                if auth != f"Bearer {parent.token}":
                    self._send_json(401, {"error": "Unauthorized"})
                    return False
                return True

            def do_POST(self) -> None:
                parent.requests.append(("POST", self.path, dict(self.headers)))
                if parent.redirect_to is not None:
                    self.send_response(302)
                    self.send_header("Location", parent.redirect_to)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    return
                if not self._check_auth():
                    return
                if parent.early_upload_status is not None:
                    status, msg = parent.early_upload_status
                    # Answer and close immediately without reading the body.
                    self._send_json(status, {"error": msg})
                    return
                parsed = urlsplit(self.path)
                if parsed.path != "/files":
                    self._send_json(404, {"error": "Not found"})
                    return
                qs = parse_qs(parsed.query)
                name = qs.get("name", ["file"])[0]
                cl = int(self.headers.get("Content-Length", "0"))
                parent.upload_started.set()
                if parent.upload_gate is not None:
                    parent.upload_gate.wait(timeout=10)
                h = hashlib.sha256()
                buf = bytearray()
                remaining = cl
                while remaining > 0:
                    chunk = self.rfile.read(min(256 * 1024, remaining))
                    if not chunk:
                        self._send_json(400, {"error": "Incomplete upload body."})
                        return
                    h.update(chunk)
                    if not parent.stream_sink_only:
                        buf.extend(chunk)
                    remaining -= len(chunk)
                parent.last_upload_hash = h.hexdigest()
                parent.last_upload_size = cl
                fid = _make_id()
                if not parent.stream_sink_only:
                    parent.files[fid] = (name, bytes(buf))
                self._send_json(
                    201,
                    {
                        "id": fid,
                        "name": name,
                        "size": cl,
                        "expires_at": "2026-12-20T00:00:00Z",
                    },
                )

            def do_GET(self) -> None:
                parent.requests.append(("GET", self.path, dict(self.headers)))
                if parent.redirect_to is not None:
                    self.send_response(302)
                    self.send_header("Location", parent.redirect_to)
                    self.send_header("Content-Length", "0")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.close_connection = True
                    return
                if not self._check_auth():
                    return
                parsed = urlsplit(self.path)
                if not parsed.path.startswith("/files/"):
                    self._send_json(404, {"error": "Not found"})
                    return
                fid = parsed.path[len("/files/") :]
                item = parent.files.get(fid)
                if item is None:
                    self._send_json(404, {"error": "File not found."})
                    return
                name, data = item
                disp = parent.raw_disposition or _content_disposition(name)
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Disposition", disp)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                if parent.truncate_download_to is not None:
                    self.wfile.write(data[: parent.truncate_download_to])
                    self.wfile.flush()
                    return
                parent.download_started.set()
                if parent.download_gate is not None:
                    # Send one chunk, then block until released or client disconnects.
                    self.wfile.write(data[:1024])
                    self.wfile.flush()
                    parent.download_gate.wait(timeout=10)
                    with contextlib.suppress(OSError):
                        self.wfile.write(data[1024:])
                        self.wfile.flush()
                    return
                for i in range(0, len(data), 256 * 1024):
                    self.wfile.write(data[i : i + 256 * 1024])
                self.wfile.flush()

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> FakeFileServer:
        self.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()


def _async_test(timeout: float = 20.0):
    def decorate(fn):
        def wrapper(self: unittest.TestCase) -> None:
            try:
                asyncio.run(asyncio.wait_for(fn(self), timeout))
            except TimeoutError:
                self.fail(f"{fn.__name__} timed out after {timeout}s")

        wrapper.__name__ = fn.__name__
        wrapper.__doc__ = fn.__doc__
        return wrapper

    return decorate


class FileClientTests(unittest.TestCase):
    @_async_test()
    async def test_round_trip_equal_bytes_and_content_length(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "hello world.bin"
            payload = bytes(range(256)) * 500 + b"tail"
            src.write_bytes(payload)

            client = FileClient(srv.url, srv.token)
            uploaded = await client.upload(src)
            self.assertEqual(uploaded.name, "hello world.bin")
            self.assertEqual(uploaded.size, len(payload))
            # Verify Content-Length header was sent.
            method, _path, headers = srv.requests[0]
            self.assertEqual(method, "POST")
            self.assertEqual(headers.get("Content-Length"), str(len(payload)))

            out_dir = Path(tmp) / "downloads"
            out_dir.mkdir()
            downloaded = await client.download(uploaded.id, out_dir)
            self.assertEqual(downloaded.path, out_dir / "hello world.bin")
            self.assertEqual(downloaded.size, len(payload))
            self.assertEqual(downloaded.path.read_bytes(), payload)

    @_async_test(timeout=30.0)
    async def test_large_file_streams_with_flat_memory(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            srv.stream_sink_only = True
            big_path = Path(tmp) / "big.bin"
            chunk = b"A" * (1024 * 1024)
            expected_hash = hashlib.sha256()
            size_mb = 24
            with big_path.open("wb") as fh:
                for _ in range(size_mb):
                    fh.write(chunk)
                    expected_hash.update(chunk)

            client = FileClient(srv.url, srv.token)
            tracemalloc.start()
            try:
                uploaded = await client.upload(big_path)
                _current, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

            self.assertEqual(uploaded.size, size_mb * 1024 * 1024)
            self.assertEqual(srv.last_upload_hash, expected_hash.hexdigest())
            # Must not buffer the 24 MiB file in memory.
            self.assertLess(peak, 4 * 1024 * 1024, f"peak memory too high: {peak}")

    @_async_test()
    async def test_missing_file_directory_and_fifo_rejected_without_hanging(
        self,
    ) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            client = FileClient(srv.url, srv.token)

            with self.assertRaises(FileTransferError) as missing_cm:
                await client.upload(Path(tmp) / "does-not-exist.txt")
            self.assertIn("not found", str(missing_cm.exception).lower())

            with self.assertRaises(FileTransferError) as dir_cm:
                await client.upload(Path(tmp))
            self.assertIn("directory", str(dir_cm.exception).lower())

            fifo = Path(tmp) / "pipe.fifo"
            os.mkfifo(fifo)
            with self.assertRaises(FileTransferError) as fifo_cm:
                await client.upload(fifo)
            self.assertIn("fifo", str(fifo_cm.exception).lower())
            self.assertEqual(srv.requests, [])

    @_async_test()
    async def test_http_errors_and_early_close_show_server_message(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            # Make file larger than typical TCP send buffer so early close triggers broken pipe.
            big = Path(tmp) / "payload.bin"
            big.write_bytes(b"X" * (4 * 1024 * 1024))

            # 401 early close (wrong token).
            bad_client = FileClient(srv.url, "wrong-token")
            with self.assertRaises(FileHttpError) as cm401:
                await bad_client.upload(big)
            self.assertEqual(cm401.exception.status, 401)
            self.assertNotIn("broken pipe", str(cm401.exception).lower())

            # 413 early close.
            client = FileClient(srv.url, srv.token)
            srv.early_upload_status = (
                413,
                "File exceeds maximum size of 1048576 bytes.",
            )
            with self.assertRaises(FileHttpError) as cm413:
                await client.upload(big)
            self.assertEqual(cm413.exception.status, 413)
            self.assertIn("maximum size", str(cm413.exception))
            self.assertNotIn("broken pipe", str(cm413.exception).lower())

            # 507 early close.
            srv.early_upload_status = (507, "File staging area is full.")
            with self.assertRaises(FileHttpError) as cm507:
                await client.upload(big)
            self.assertEqual(cm507.exception.status, 507)
            self.assertIn("full", str(cm507.exception).lower())
            self.assertNotIn("broken pipe", str(cm507.exception).lower())

            # 408 timeout.
            srv.early_upload_status = (408, "Upload stalled for 30s without data.")
            with self.assertRaises(FileHttpError) as cm408:
                await client.upload(big)
            self.assertEqual(cm408.exception.status, 408)
            self.assertIn("stalled", str(cm408.exception).lower())

            # 404 on download.
            srv.early_upload_status = None
            with self.assertRaises(FileHttpError) as cm404:
                await client.download(_make_id(), Path(tmp))
            self.assertEqual(cm404.exception.status, 404)
            self.assertIn("not found", str(cm404.exception).lower())

    @_async_test()
    async def test_redirect_refused_and_server_not_running(self) -> None:
        with (
            FakeFileServer() as srv,
            FakeFileServer() as other,
            tempfile.TemporaryDirectory() as tmp,
        ):
            f = Path(tmp) / "a.txt"
            f.write_bytes(b"hi")
            srv.redirect_to = f"{other.url}/files"
            client = FileClient(srv.url, srv.token)
            with self.assertRaises(FileHttpError) as cm:
                await client.upload(f)
            self.assertEqual(cm.exception.status, 302)
            self.assertIn("redirect", str(cm.exception).lower())
            # Token was never sent to the redirect target.
            self.assertEqual(other.requests, [])

            # Server not running on a closed port.
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                dead_port = sock.getsockname()[1]
            dead_client = FileClient(f"http://127.0.0.1:{dead_port}", srv.token)
            with self.assertRaises(FileTransferError) as conn_cm:
                await dead_client.upload(f)
            self.assertIn("cannot connect", str(conn_cm.exception).lower())

    @_async_test()
    async def test_truncated_download_leaves_nothing_behind(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            fid = _make_id()
            srv.files[fid] = ("report.bin", b"0123456789" * 1000)
            srv.truncate_download_to = 50

            out_dir = Path(tmp) / "out"
            out_dir.mkdir()
            client = FileClient(srv.url, srv.token)
            with self.assertRaises(FileTransferError) as cm:
                await client.download(fid, out_dir)
            self.assertIn("incomplete", str(cm.exception).lower())
            # No target file and no stray temp file.
            self.assertEqual(list(out_dir.iterdir()), [])

    @_async_test()
    async def test_hostile_server_names_and_no_overwrite(self) -> None:
        cases = [
            ('attachment; filename="../../x"', "x"),
            ("attachment; filename*=UTF-8''a%0Ab.txt", "ab.txt"),
            ("attachment; filename*=UTF-8''%1B%5B31mred.txt%1B%5B0m", "red.txt"),
            ("attachment; filename*=UTF-8''%E5%A0%B1%E5%91%8A.csv", "報告.csv"),
        ]
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            client = FileClient(srv.url, srv.token)
            for idx, (disp, expected_name) in enumerate(cases):
                fid = _make_id()
                srv.files[fid] = ("ignored", f"body-{idx}".encode())
                srv.raw_disposition = disp
                out_dir = Path(tmp) / f"case-{idx}"
                out_dir.mkdir()
                dl = await client.download(fid, out_dir)
                self.assertEqual(dl.name, expected_name)
                self.assertEqual(dl.path, out_dir / expected_name)
                self.assertEqual(dl.path.read_bytes(), f"body-{idx}".encode())

            # Existing target is never overwritten.
            existing_dir = Path(tmp) / "existing"
            existing_dir.mkdir()
            existing_file = existing_dir / "keep.txt"
            existing_file.write_bytes(b"original-content")
            fid = _make_id()
            srv.files[fid] = ("keep.txt", b"new-content")
            srv.raw_disposition = None
            with self.assertRaises(FileTransferError) as cm:
                await client.download(fid, existing_dir)
            self.assertIn("already exists", str(cm.exception).lower())
            self.assertEqual(existing_file.read_bytes(), b"original-content")
            self.assertEqual(list(existing_dir.iterdir()), [existing_file])

    @_async_test()
    async def test_local_problems_are_readable_errors(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            client = FileClient(srv.url, srv.token)
            fid = _make_id()
            srv.files[fid] = ("a.txt", b"content")
            locked = Path(tmp) / "locked"
            locked.mkdir(mode=0o500)
            if os.geteuid() != 0:  # modes do not stop root, as in some CI containers
                with self.assertRaisesRegex(FileTransferError, "Permission denied"):
                    await client.download(fid, locked)
            full = mock.Mock(side_effect=OSError(errno.ENOSPC, "No space left"))
            with mock.patch("weftline_files.tempfile.mkstemp", full):
                with self.assertRaisesRegex(FileTransferError, "No space left"):
                    await client.download(fid, tmp)
            with self.assertRaises(FileTransferError):
                await client.upload("nul\0byte")
            with self.assertRaisesRegex(FileTransferError, "size of this file"):
                await client.upload("/proc/version")
            source = Path(tmp) / "a.txt"
            source.write_bytes(b"content")
            with self.assertRaises(FileTransferError):
                await FileClient(f"{srv.url}/a b", srv.token).upload(source)

            # A disk without hard links: still never overwrites.
            no_links = mock.Mock(side_effect=OSError(errno.EPERM, "no links"))
            with mock.patch("weftline_files.os.link", no_links):
                got = await client.download(fid, Path(tmp) / "new.txt")
                self.assertEqual(got.path.read_bytes(), b"content")

                def appears(*_: Any) -> None:
                    (Path(tmp) / "race.txt").write_bytes(b"mine")
                    raise OSError(errno.EPERM, "no links")

                no_links.side_effect = appears
                with self.assertRaisesRegex(FileTransferError, "already exists"):
                    await client.download(fid, Path(tmp) / "race.txt")
            self.assertEqual((Path(tmp) / "race.txt").read_bytes(), b"mine")
            left = [p.name for p in Path(tmp).glob(".weftline-dl-*")]
            self.assertEqual(left, [])

    def test_sanitize_filename_edge_cases(self) -> None:
        self.assertEqual(sanitize_filename("../../etc/passwd"), "passwd")
        self.assertEqual(sanitize_filename(".."), "file")
        self.assertEqual(sanitize_filename("."), "file")
        self.assertEqual(sanitize_filename(""), "file")
        self.assertEqual(sanitize_filename("a\r\nb"), "ab")
        self.assertEqual(sanitize_filename("\x1b[31mchart.png\x1b[0m"), "chart.png")
        self.assertEqual(sanitize_filename("銷售報表.csv"), "銷售報表.csv")
        self.assertEqual(format_size(47 * 1024), "47 KB")
        self.assertEqual(format_size(int(14.2 * 1024 * 1024)), "14.2 MB")

    @_async_test()
    async def test_cancel_during_upload_and_download(self) -> None:
        with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
            client = FileClient(srv.url, srv.token)
            src = Path(tmp) / "slow.bin"
            src.write_bytes(b"Z" * (1024 * 1024))

            # Cancel during upload.
            srv.upload_gate = threading.Event()
            task = asyncio.create_task(client.upload(src))
            await asyncio.to_thread(srv.upload_started.wait, 5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            srv.upload_gate.set()

            # Cancel during download leaves no temp file behind.
            fid = _make_id()
            srv.files[fid] = ("slow-dl.bin", b"W" * (1024 * 1024))
            srv.download_gate = threading.Event()
            out_dir = Path(tmp) / "dl"
            out_dir.mkdir()
            dl_task = asyncio.create_task(client.download(fid, out_dir))
            await asyncio.to_thread(srv.download_started.wait, 5)
            dl_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await dl_task
            srv.download_gate.set()
            self.assertEqual(list(out_dir.iterdir()), [])


class CliFilesTests(unittest.TestCase):
    @_async_test()
    async def test_without_token_reports_unconfigured_and_cli_works(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        await core.start()
        try:
            chat, client, out = tp.make_chat(core)
            await client.subscribe(chat.subscription, tp.FILTER)
            task = await tp.start_client(core, client)
            try:
                lines = iter(
                    ["/upload foo.txt", "/download file_" + "a" * 26, "/bogus", "/quit"]
                )

                async def readline() -> str | None:
                    return next(lines, None)

                await chat.repl(readline)
                rendered = out.getvalue()
                self.assertEqual(rendered.count("not configured"), 2)
                self.assertIn("[unknown command] /bogus", rendered)
            finally:
                await chat.stop()
                await tp.stop_client(client, task)
        finally:
            await core.stop()

    @_async_test()
    async def test_upload_attachments_in_run_start_resend_and_reset_quit(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        await core.start()
        try:
            with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
                f1 = Path(tmp) / "my data.csv"
                f1.write_bytes(b"a,b\n1,2\n")
                f2 = Path(tmp) / "notes.txt"
                f2.write_bytes(b"hello")

                out = io.StringIO()
                file_client = FileClient(srv.url, srv.token)
                chat = Chat(
                    None, "assistant", "default", out=out, file_client=file_client
                )
                client = WeftlineClient(
                    core.url,
                    core.token,
                    "cli/0.1.0",
                    on_event=chat.on_event,
                    initial_backoff=0.01,
                    max_backoff=0.05,
                )
                chat.client = client
                await client.subscribe(chat.subscription, tp.FILTER)
                task = await tp.start_client(core, client)
                try:
                    # First run.start fails with busy -> attachments must NOT be lost!
                    # Second run.start drops the reply -> client resends with same attachments!
                    core.run_start_error = "busy"
                    core.drop_run_start_reply = True
                    q: asyncio.Queue[str | None] = asyncio.Queue()
                    await q.put(f'/upload "{f1}"')
                    await q.put(f"/upload {f2}")
                    await q.put("/reset")
                    await q.put("please analyze")

                    repl_task = asyncio.create_task(chat.repl(q.get))
                    # Wait for first (rejected) run.start attempt.
                    await core.run_start_queue.get()
                    while not chat.attachments:
                        await asyncio.sleep(0.01)
                    self.assertEqual(len(chat.attachments), 2)

                    # Send again; reply is dropped once so client reconnects and resends.
                    await q.put("try again")
                    first_try = await core.run_start_queue.get()
                    resent = await core.run_start_queue.get()
                    self.assertEqual(first_try["request_id"], resent["request_id"])
                    self.assertEqual(first_try["input"], resent["input"])
                    while "[resent]" not in out.getvalue():
                        await asyncio.sleep(0.01)
                    await q.put("/quit")
                    await repl_task

                    sent_text = resent["input"][0]["text"]
                    self.assertTrue(sent_text.startswith("try again\n"))
                    self.assertIn("Attached file: file_", sent_text)
                    self.assertIn("my data.csv", sent_text)
                    self.assertIn("notes.txt", sent_text)
                    rendered = out.getvalue()
                    self.assertIn("is attached to your next message", rendered)
                    self.assertIn("[session reset]", rendered)
                    self.assertIn("[resent]", rendered)
                finally:
                    await chat.stop()
                    await tp.stop_client(client, task)
        finally:
            await core.stop()

    @_async_test()
    async def test_agent_output_during_upload_and_ctrl_c_cancels_transfer_only(
        self,
    ) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        await core.start()
        try:
            with FakeFileServer() as srv, tempfile.TemporaryDirectory() as tmp:
                src = Path(tmp) / "big.bin"
                src.write_bytes(b"B" * (512 * 1024))
                srv.upload_gate = threading.Event()

                out = io.StringIO()
                file_client = FileClient(srv.url, srv.token)
                chat = Chat(
                    None, "assistant", "default", out=out, file_client=file_client
                )
                client = WeftlineClient(
                    core.url,
                    core.token,
                    "cli/0.1.0",
                    on_event=chat.on_event,
                    initial_backoff=0.01,
                    max_backoff=0.05,
                )
                chat.client = client
                await client.subscribe(chat.subscription, tp.FILTER)
                task = await tp.start_client(core, client)
                try:
                    q: asyncio.Queue[str | None] = asyncio.Queue()
                    await q.put(f"/upload {src}")
                    # Queue a message behind the upload; it must wait until upload ends.
                    await q.put("after upload")

                    repl_task = asyncio.create_task(chat.repl(q.get))
                    await asyncio.to_thread(srv.upload_started.wait, 5)

                    # While upload is blocked, agent output still streams to the screen.
                    await core.send_event(
                        "message.delta",
                        {"message_id": "m1", "turn": 1, "text": "live agent output"},
                        run_id="r_live",
                        with_cursor=False,
                    )
                    while "live agent output" not in out.getvalue():
                        await asyncio.sleep(0.01)
                    # The queued "after upload" line has NOT overtaken the upload.
                    self.assertEqual(core.run_starts, [])

                    # Ctrl-C cancels the transfer only (does not quit, does not cancel runs).
                    await chat.interrupt()
                    self.assertFalse(chat.quit.is_set())
                    srv.upload_gate.set()

                    # Now the next queued line ("after upload") is processed.
                    while len(core.run_starts) < 1:
                        await asyncio.sleep(0.01)
                    self.assertEqual(
                        core.run_starts[0]["input"][0]["text"], "after upload"
                    )
                    await q.put("/quit")
                    await repl_task

                    self.assertIn("[file] transfer cancelled", out.getvalue())
                finally:
                    await chat.stop()
                    await tp.stop_client(client, task)
        finally:
            await core.stop()

    @_async_test()
    async def test_export_tool_completed_prints_clean_download_hint(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        await core.start()
        try:
            chat, client, out = tp.make_chat(core)
            await client.subscribe(chat.subscription, tp.FILTER)
            task = await tp.start_client(core, client)
            try:
                fid = _make_id()
                # Valid .export with hostile name in tool text.
                await core.send_event(
                    "tool.completed",
                    {
                        "tool": "workspace.export",
                        "outcome": "ok",
                        "text": (
                            f"Exported /work/chart.png\n"
                            f"file_id: {fid}\n"
                            f"name: ../../\x1b[31mchart.png\x1b[0m\n"
                            f"size: {47 * 1024} bytes"
                        ),
                    },
                    run_id="r1",
                )
                # Invalid file_id -> must NOT print a download hint.
                await core.send_event(
                    "tool.completed",
                    {
                        "tool": "workspace.export",
                        "outcome": "ok",
                        "text": "file_id: ../evil\nname: x.png\nsize: 10 bytes",
                    },
                    run_id="r1",
                )
                # Non-.export tool -> must NOT print a download hint.
                await core.send_event(
                    "tool.completed",
                    {
                        "tool": "workspace.run",
                        "outcome": "ok",
                        "text": f"file_id: {fid}\nname: x.png\nsize: 10 bytes",
                    },
                    run_id="r1",
                )
                while chat.last_cursor < 3:
                    await asyncio.sleep(0.01)

                rendered = out.getvalue()
                expected = f"[file] chart.png (47 KB): /download {fid}"
                file_lines = [
                    line for line in rendered.splitlines() if line.startswith("[file]")
                ]
                self.assertEqual(file_lines, [expected], rendered)
            finally:
                await chat.stop()
                await tp.stop_client(client, task)
        finally:
            await core.stop()


class CliImageTests(unittest.TestCase):
    PNG = b"\x89PNG\r\n\x1a\n" + b"SECRET_IMAGE_DATA_ONE"
    JPEG = b"\xff\xd8\xff\xe0" + b"SECRET_IMAGE_DATA_TWO"
    WEBP = b"RIFF\x18\x00\x00\x00WEBP" + b"SECRET_IMAGE_DATA_THREE"

    async def _wait_for(self, predicate, timeout: float = 5.0) -> None:
        async def loop() -> None:
            while not predicate():
                await asyncio.sleep(0.01)

        await asyncio.wait_for(loop(), timeout)

    async def _connect(self, core, blob):
        import test_plugins as tp

        await core.start()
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
        upload_client = WeftlineClient(
            f"ws://127.0.0.1:{blob.port}/plugin/v1", core.token, "cli/0.1.0"
        )

        async def upload_image(path_or_bytes, mime_type=None):
            return await upload_client.upload_image(path_or_bytes, mime_type)

        client.upload_image = upload_image  # type: ignore[method-assign]
        chat.client = client
        await client.subscribe(chat.subscription, tp.FILTER)
        task = await tp.start_client(core, client)
        await asyncio.wait_for(core.subscribe_queue.get(), 5)
        return chat, client, out, task

    @_async_test()
    async def test_image_commands_attach_text_first_and_reset_keeps_images(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            home.mkdir()
            f1 = Path(tmp) / "my photo.png"
            f1.write_bytes(self.PNG)
            f2 = home / "small.jpg"
            f2.write_bytes(self.JPEG)
            f3 = Path(tmp) / "third.webp"
            f3.write_bytes(self.WEBP)
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                with mock.patch.dict(os.environ, {"HOME": str(home)}):
                    chat, client, out, task = await self._connect(core, blob)
                    await q.put(f'/image "{f1}"')
                    await q.put("/image ~/small.jpg")
                    await q.put(f"/image {f3}")
                    await q.put("/reset")
                    await q.put("look at these")
                    repl_task = asyncio.create_task(chat.repl(q.get))
                    req = await asyncio.wait_for(core.run_start_queue.get(), 10)
                    self.assertEqual(
                        req["input"],
                        [
                            {"type": "text", "text": "look at these"},
                            {"type": "image", "blob_id": "blob_1"},
                            {"type": "image", "blob_id": "blob_2"},
                            {"type": "image", "blob_id": "blob_3"},
                        ],
                    )
                    self.assertEqual(req["when_busy"], "steer")
                    self.assertEqual(
                        [u["content_type"] for u in blob.uploads],
                        ["image/png", "image/jpeg", "image/webp"],
                    )
                    self.assertEqual(
                        [u["body"] for u in blob.uploads],
                        [self.PNG, self.JPEG, self.WEBP],
                    )
                    rendered = out.getvalue()
                    self.assertIn("[session reset]", rendered)
                    for name, payload in (
                        ("my photo.png", self.PNG),
                        ("small.jpg", self.JPEG),
                        ("third.webp", self.WEBP),
                    ):
                        self.assertIn(
                            f"[image] {name} ({format_size(len(payload))}) "
                            "is attached to your next message",
                            rendered,
                        )
                    self.assertEqual(
                        rendered.count("is attached to your next message"), 3
                    )
                    self.assertNotIn("SECRET_IMAGE_DATA", rendered)
                    self.assertNotIn(core.token, rendered)
                    await self._wait_for(lambda: bool(chat.open_runs))
                    await core.send_event(
                        "run.completed", {}, run_id=chat.open_runs[0]
                    )
                    await asyncio.wait_for(core.ack_queue.get(), 5)
                    await q.put("/quit")
                    await asyncio.wait_for(repl_task, 5)
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test(30)
    async def test_image_limit_and_empty_line_sends_images_alone(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "pic.png"
            f.write_bytes(self.PNG)
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                for _ in range(11):
                    await q.put(f"/image {f}")
                await q.put("")
                repl_task = asyncio.create_task(chat.repl(q.get))
                req = await asyncio.wait_for(core.run_start_queue.get(), 10)
                self.assertEqual(
                    req["input"],
                    [
                        {"type": "image", "blob_id": f"blob_{i}"}
                        for i in range(1, 11)
                    ],
                )
                self.assertEqual(len(blob.uploads), 10)
                rendered = out.getvalue()
                self.assertIn(
                    "at most 10 images can be attached to one message", rendered
                )
                self.assertEqual(
                    rendered.count("is attached to your next message"), 10
                )
                await self._wait_for(lambda: bool(chat.open_runs))
                await core.send_event(
                    "run.completed", {}, run_id=chat.open_runs[0]
                )
                await asyncio.wait_for(core.ack_queue.get(), 5)
                await q.put("/quit")
                await asyncio.wait_for(repl_task, 5)
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test()
    async def test_refused_image_message_is_not_sent_and_shows_the_text(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "pic.png"
            f.write_bytes(self.PNG)
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                core.run_start_error = "invalid"
                await q.put(f"/image {f}")
                await q.put("what is this?\x1b[2J")
                repl_task = asyncio.create_task(chat.repl(q.get))
                first = await asyncio.wait_for(core.run_start_queue.get(), 10)
                self.assertEqual(
                    first["input"],
                    [
                        {"type": "text", "text": "what is this?\x1b[2J"},
                        {"type": "image", "blob_id": "blob_1"},
                    ],
                )
                self.assertEqual(len(blob.uploads), 1)
                await self._wait_for(
                    lambda: "your text was" in out.getvalue()
                    and out.getvalue().endswith("> ")
                )
                rendered = out.getvalue()
                self.assertIn("[image] message not sent (invalid: test error)", rendered)
                self.assertIn("[image] your text was: what is this?\\x1b[2J", rendered)
                self.assertNotIn("\x1b[2J", rendered)
                self.assertEqual(chat.images, [])
                self.assertNotIn("SECRET_IMAGE_DATA", rendered)
                self.assertNotIn(core.token, rendered)
                await q.put("/quit")
                await asyncio.wait_for(repl_task, 5)
                self.assertEqual(len(core.run_starts), 1)
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test()
    async def test_image_only_not_found_and_bad_uploads_keep_prompt(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            valid = Path(tmp) / "valid.png"
            valid.write_bytes(self.PNG)
            bad = Path(tmp) / "bad.txt"
            bad.write_text("not an image", encoding="utf-8")
            missing = Path(tmp) / "missing.png"
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                core.run_start_error = "not_found"
                await q.put(f"/image {missing}")
                await q.put(f"/image {bad}")
                await q.put(f"/image {valid}")
                await q.put("")
                repl_task = asyncio.create_task(chat.repl(q.get))
                req = await asyncio.wait_for(core.run_start_queue.get(), 10)
                self.assertEqual(
                    req["input"], [{"type": "image", "blob_id": "blob_1"}]
                )
                await self._wait_for(
                    lambda: "[image] message not sent (not_found: test error)"
                    in out.getvalue()
                    and out.getvalue().endswith("> ")
                )
                rendered = out.getvalue()
                self.assertEqual(rendered.count("upload failed"), 2)
                self.assertIn("unsupported image type", rendered)
                self.assertEqual(
                    rendered.count("message not sent (not_found: test error)"), 1
                )
                self.assertEqual(chat.images, [])
                self.assertEqual(chat.pending, {})
                self.assertEqual(len(blob.uploads), 1)
                await q.put("/quit")
                await asyncio.wait_for(repl_task, 5)
                self.assertEqual(len(core.run_starts), 1)
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test()
    async def test_image_message_retry_after_disconnect_uses_same_request(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "pic.png"
            f.write_bytes(self.PNG)
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                core.drop_run_start_reply = True
                await q.put(f"/image {f}")
                await q.put("retry this")
                repl_task = asyncio.create_task(chat.repl(q.get))
                first = await asyncio.wait_for(core.run_start_queue.get(), 10)
                second = await asyncio.wait_for(core.run_start_queue.get(), 10)
                self.assertEqual(first, second)
                self.assertEqual(first["when_busy"], "steer")
                self.assertEqual(
                    first["input"],
                    [
                        {"type": "text", "text": "retry this"},
                        {"type": "image", "blob_id": "blob_1"},
                    ],
                )
                self.assertEqual(len(core.run_starts), 2)
                self.assertEqual(len(core.runs), 1)
                self.assertEqual(len(blob.uploads), 1)
                await self._wait_for(
                    lambda: "[resent]" in out.getvalue() and bool(chat.open_runs)
                )
                await core.send_event(
                    "run.completed", {}, run_id=chat.open_runs[0]
                )
                await asyncio.wait_for(core.ack_queue.get(), 5)
                await q.put("/quit")
                await asyncio.wait_for(repl_task, 5)
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test()
    async def test_ctrl_c_cancels_image_upload_in_progress(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "slow.png"
            f.write_bytes(self.PNG)
            gate = threading.Event()
            blob.upload_gate = gate
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                await q.put(f"/image {f}")
                repl_task = asyncio.create_task(chat.repl(q.get))
                started = await asyncio.wait_for(
                    asyncio.to_thread(blob.upload_started.wait, 5), 10
                )
                self.assertTrue(started)
                await chat.interrupt()
                await self._wait_for(
                    lambda: "[image] transfer cancelled" in out.getvalue()
                )
                gate.set()
                self.assertEqual(chat.images, [])
                self.assertEqual(core.run_starts, [])
                self.assertEqual(len(blob.uploads), 1)
                self.assertNotIn("SECRET_IMAGE_DATA", out.getvalue())
                await q.put("/quit")
                await asyncio.wait_for(repl_task, 5)
            finally:
                gate.set()
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()

    @_async_test()
    async def test_quit_with_attached_image_does_not_send(self) -> None:
        import test_plugins as tp

        core = tp.FakeCore()
        with tp.FakeBlobServer(token=core.token) as blob, tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "pic.png"
            f.write_bytes(self.PNG)
            chat = client = task = repl_task = None
            q: asyncio.Queue[str | None] = asyncio.Queue()
            try:
                chat, client, out, task = await self._connect(core, blob)
                await q.put(f"/image {f}")
                await q.put("/quit")
                repl_task = asyncio.create_task(chat.repl(q.get))
                await asyncio.wait_for(repl_task, 5)
                self.assertTrue(chat.quit.is_set())
                self.assertEqual(len(chat.images), 1)
                self.assertEqual(core.run_starts, [])
            finally:
                if repl_task is not None and not repl_task.done():
                    repl_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                        await asyncio.wait_for(repl_task, 5)
                if chat is not None and client is not None and task is not None:
                    await chat.stop()
                    await tp.stop_client(client, task)
                await core.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
