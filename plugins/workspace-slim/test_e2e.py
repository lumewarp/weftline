#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin", "websockets>=15,<18"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""End-to-end tests for the workspace-slim plugin through Weftline core.

Build the workspace-slim image and core binary first:

    ./plugins/workspace-slim/build.sh
    cargo build --release -p weftline

Run the suite:

    uv run plugins/workspace-slim/test_e2e.py
"""

from __future__ import annotations

import asyncio
import atexit
import base64
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from weftline_files import FileClient, format_size
from weftline_plugin import ConnectionLost, FatalError, WeftlineClient

REPO_ROOT = Path(__file__).resolve().parents[2]
IMAGE_NAME = os.environ.get("WORKSPACE_SLIM_E2E_IMAGE", "weftline-workspace-slim")
CLI_TOKEN = "slim-e2e-cli-token-0123456789"
WS_TOKEN = "slim-e2e-ws-token-0123456789"
WS_FILES_TOKEN = "slim-e2e-ws-files-token-0123456789"
ENV_CANARY_KEY = "WORKSPACE_SLIM_E2E_ENV_CANARY"
ENV_CANARY_VAL = "slim-env-canary-secret-42"
FILE_CANARY_PATH = "/tmp/slim-e2e-canary.txt"
FILE_CANARY_VAL = "slim-file-canary-secret-77"
SESSION_CANARY_VAL = "slim-other-session-secret-99"
RESERVED_PORTS = {8000, 8001, 8002, 8003, 8787}

_TRACKED_CONTAINERS: set[str] = set()
_TRACKED_VOLUMES: set[str] = set()
_TRACKED_PIDS: set[int] = set()
_TRACKED_DIRS: set[Path] = set()


def _cleanup_all() -> None:
    for pid in list(_TRACKED_PIDS):
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGKILL)
        _TRACKED_PIDS.discard(pid)
    for name in list(_TRACKED_CONTAINERS):
        subprocess.run(
            ["docker", "rm", "-f", name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_CONTAINERS.discard(name)
    for vol in list(_TRACKED_VOLUMES):
        subprocess.run(
            ["docker", "volume", "rm", "-f", vol],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_VOLUMES.discard(vol)
    for path in list(_TRACKED_DIRS):
        shutil.rmtree(path, ignore_errors=True)
        _TRACKED_DIRS.discard(path)


atexit.register(_cleanup_all)


def _handle_signal(signum: int, _frame: Any) -> None:
    _cleanup_all()
    raise SystemExit(128 + signum)


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def _find_core_binary() -> Path | None:
    override = os.environ.get("WEFTLINE_BIN")
    if override:
        p = Path(override)
        return p if p.is_file() and os.access(p, os.X_OK) else None
    for candidate in (
        REPO_ROOT / "target" / "release" / "weftline",
        REPO_ROOT / "target" / "debug" / "weftline",
    ):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return None


def _check_prereqs() -> tuple[str | None, Path | None]:
    if shutil.which("docker") is None:
        return "docker CLI is not installed", None
    probe = subprocess.run(
        ["docker", "info"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=10,
        check=False,
    )
    if probe.returncode != 0:
        return "docker daemon is not reachable", None
    img = subprocess.run(
        ["docker", "image", "inspect", IMAGE_NAME],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=10,
        check=False,
    )
    if img.returncode != 0:
        return (
            f"Docker image {IMAGE_NAME!r} is not built "
            "(run ./plugins/workspace-slim/build.sh)",
            None,
        )
    core_bin = _find_core_binary()
    if core_bin is None:
        return (
            "weftline binary is missing (run cargo build --release -p weftline)",
            None,
        )
    return None, core_bin


def _free_port() -> int:
    for _ in range(50):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port not in RESERVED_PORTS:
            return port
    raise RuntimeError("could not allocate a free port")


async def _wait_until(
    predicate: Callable[[], Any], *, timeout: float = 20.0, interval: float = 0.05
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = predicate()
        if asyncio.iscoroutine(res):
            res = await res
        if res:
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _is_image_user_msg(msg: dict[str, Any]) -> bool:
    if msg.get("role") != "user":
        return False
    content = msg.get("content")
    return isinstance(content, list) and any(
        isinstance(p, dict) and p.get("type") == "image_url" for p in content
    )


def _turn_tool_results(req: dict[str, Any]) -> list[str]:
    messages = req.get("messages", [])
    last_user_idx = -1
    for i, msg in enumerate(messages):
        if msg.get("role") == "user" and not _is_image_user_msg(msg):
            last_user_idx = i
    out: list[str] = []
    for msg in messages[last_user_idx + 1 :]:
        if msg.get("role") == "tool":
            content = msg.get("content")
            out.append(content if isinstance(content, str) else json.dumps(content))
    return out


def _last_user_text(req: dict[str, Any]) -> str:
    for msg in reversed(req.get("messages", [])):
        if msg.get("role") == "user" and not _is_image_user_msg(msg):
            content = msg.get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return "".join(
                    p.get("text", "") for p in content if isinstance(p, dict)
                )
    return ""


def _extract_request_images(req: dict[str, Any]) -> list[str]:
    found: list[str] = []
    for msg in req.get("messages", []):
        content = msg.get("content")
        if isinstance(content, list):
            for part in content:
                if isinstance(part, dict) and part.get("type") == "image_url":
                    url = part.get("image_url", {}).get("url", "")
                    if isinstance(url, str):
                        found.append(url)
    return found


class FakeLlm:
    """Minimal OpenAI-compatible streaming Chat Completions server."""

    def __init__(self, handler: Callable[[dict[str, Any]], dict[str, Any]]) -> None:
        self.handler = handler
        self.requests: list[dict[str, Any]] = []
        self._server: asyncio.Server | None = None
        self.port = 0

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve_conn, "127.0.0.1", 0)
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _serve_conn(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            header_bytes = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10.0)
            headers: dict[str, str] = {}
            for line in header_bytes.decode("latin-1").split("\r\n")[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            body = await asyncio.wait_for(
                reader.readexactly(int(headers.get("content-length", "0"))), 10.0
            )
            req = json.loads(body.decode("utf-8"))
            self.requests.append(req)

            reply = self.handler(req)
            model = str(req.get("model", "fake-model"))
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/event-stream\r\n"
                b"Cache-Control: no-cache\r\n"
                b"Connection: close\r\n\r\n"
            )
            for chunk in self._build_chunks(model, reply):
                writer.write(f"data: {json.dumps(chunk)}\n\n".encode("utf-8"))
            writer.write(b"data: [DONE]\n\n")
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    @staticmethod
    def _chunk(
        model: str, delta: dict[str, Any], finish_reason: str | None
    ) -> dict[str, Any]:
        return {
            "id": "chatcmpl-slim-e2e",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        }

    def _build_chunks(self, model: str, reply: dict[str, Any]) -> list[dict[str, Any]]:
        if reply["type"] == "tool":
            args_json = json.dumps(reply["arguments"])
            return [
                self._chunk(
                    model,
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": f"call_slim_{uuid.uuid4().hex[:8]}",
                                "type": "function",
                                "function": {"name": reply["name"], "arguments": ""},
                            }
                        ],
                    },
                    None,
                ),
                self._chunk(
                    model,
                    {
                        "tool_calls": [
                            {"index": 0, "function": {"arguments": args_json}}
                        ]
                    },
                    None,
                ),
                self._chunk(model, {}, "tool_calls"),
            ]
        return [
            self._chunk(model, {"role": "assistant", "content": reply["text"]}, None),
            self._chunk(model, {}, "stop"),
        ]


class SlimContainer:
    """Manages a hardened `workspace-slim` container and its `/data` volume."""

    def __init__(self, *, tag: str) -> None:
        self.name = f"weftline-slim-e2e-{tag}"
        self.volume = f"weftline-slim-e2e-data-{tag}"
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.url = f"{self.base_url}/mcp"

    def start(self) -> None:
        _TRACKED_VOLUMES.add(self.volume)
        _TRACKED_CONTAINERS.add(self.name)
        cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            self.name,
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,size=64m",
            "--memory",
            "5g",
            "--memory-swap",
            "5g",
            "--pids-limit",
            "512",
            "--cpus",
            "4",
            "-v",
            f"{self.volume}:/data",
            "-p",
            f"127.0.0.1:{self.port}:8003",
            "-e",
            f"WORKSPACE_TOKEN={WS_TOKEN}",
            "-e",
            f"WORKSPACE_FILES_TOKEN={WS_FILES_TOKEN}",
            "-e",
            f"{ENV_CANARY_KEY}={ENV_CANARY_VAL}",
            IMAGE_NAME,
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=False)
        if res.returncode != 0:
            raise RuntimeError(f"failed to start workspace-slim container: {res.stderr}")
        self.wait_ready(timeout=30.0)

    def wait_ready(self, *, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                urllib.request.urlopen(self.url, timeout=1.0)
                return
            except urllib.error.HTTPError as exc:
                if exc.code in (401, 405, 406):
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError(f"workspace-slim container did not become ready:\n{self.logs()}")

    def restart(self) -> None:
        res = subprocess.run(
            ["docker", "restart", "-t", "5", self.name],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(f"docker restart failed: {res.stderr}")
        self.wait_ready(timeout=30.0)

    def stop(self) -> None:
        subprocess.run(
            ["docker", "stop", "-t", "5", self.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
            check=False,
        )

    def start_existing(self) -> None:
        res = subprocess.run(
            ["docker", "start", self.name],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(f"docker start failed: {res.stderr}")
        self.wait_ready(timeout=30.0)

    def remove_all(self) -> None:
        subprocess.run(
            ["docker", "rm", "-f", self.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_CONTAINERS.discard(self.name)
        subprocess.run(
            ["docker", "volume", "rm", "-f", self.volume],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_VOLUMES.discard(self.volume)

    def gateway_ip(self) -> str:
        res = subprocess.run(
            [
                "docker",
                "inspect",
                "--format",
                "{{range .NetworkSettings.Networks}}{{.Gateway}}{{end}}",
                self.name,
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        ip = res.stdout.strip()
        if not ip:
            raise RuntimeError("could not determine container gateway IP")
        return ip

    def exec_python(
        self, code: str, *, timeout: float = 15.0
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["docker", "exec", self.name, "python", "-c", code],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def runner_pids(self) -> list[int]:
        res = self.exec_python(
            "import os, json\n"
            "from pathlib import Path\n"
            "me = os.getpid()\n"
            "pids = []\n"
            "for e in os.listdir('/proc'):\n"
            "    if not e.isdigit() or int(e) == me: continue\n"
            "    try: cmd = Path(f'/proc/{e}/cmdline').read_bytes()\n"
            "    except OSError: continue\n"
            "    if b'/app/runner.ts' in cmd or b'/app/jail.py' in cmd:\n"
            "        pids.append(int(e))\n"
            "print(json.dumps(pids))\n"
        )
        if res.returncode != 0:
            return []
        return json.loads(res.stdout.strip() or "[]")

    def logs(self) -> str:
        res = subprocess.run(
            ["docker", "logs", self.name],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return res.stdout + res.stderr


class CoreProcess:
    """Manages a real `weftline` core subprocess with a persistent SQLite DB."""

    def __init__(
        self,
        core_bin: Path,
        *,
        llm_base_url: str,
        workspace_url: str,
        vision: bool = False,
    ) -> None:
        self.core_bin = core_bin
        self.dir = Path(tempfile.mkdtemp(prefix="weftline-slim-e2e-"))
        _TRACKED_DIRS.add(self.dir)
        (self.dir / "prompt.md").write_text("You are a test agent.\n", encoding="utf-8")
        self.config_path = self.dir / "weftline.yaml"
        vision_line = "    vision: true\n" if vision else ""
        self.config_path.write_text(
            f"""
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite

models:
  main:
    base_url: "{llm_base_url}"
    model: "fake-model"
{vision_line}
plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]

tools:
  workspace-slim:
    url: "{workspace_url}"
    token: "{WS_TOKEN}"
    timeout: 330s

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      workspace-slim.run:
        replay: unsafe
        bind:
          session_id: core.session_id
      workspace-slim.view:
        replay: safe
        timeout: 90s
        bind:
          session_id: core.session_id
      workspace-slim.import:
        replay: safe
        timeout: 180s
        bind:
          session_id: core.session_id
      workspace-slim.export:
        replay: safe
        timeout: 180s
        bind:
          session_id: core.session_id

limits:
  llm:
    concurrency: 4
  queue:
    max: 100
  tools:
    workspace-slim:
      concurrency: 4
""".lstrip(),
            encoding="utf-8",
        )
        self.proc: asyncio.subprocess.Process | None = None
        self.ws_url = ""
        self._stderr_lines: list[str] = []
        self._drain_tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        self.proc = await asyncio.create_subprocess_exec(
            str(self.core_bin),
            "--config",
            str(self.config_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={**os.environ, "RUST_LOG": "info"},
        )
        _TRACKED_PIDS.add(self.proc.pid)
        assert self.proc.stdout is not None and self.proc.stderr is not None

        async def drain_stderr(stream: asyncio.StreamReader) -> None:
            while True:
                line = await stream.readline()
                if not line:
                    break
                self._stderr_lines.append(line.decode("utf-8", errors="replace"))

        self._drain_tasks.append(asyncio.create_task(drain_stderr(self.proc.stderr)))

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            raw = await asyncio.wait_for(
                self.proc.stdout.readline(),
                timeout=max(0.1, deadline - time.monotonic()),
            )
            if not raw:
                raise RuntimeError(
                    f"weftline exited early (code={await self.proc.wait()}):\n{self.stderr()}"
                )
            text = raw.decode("utf-8", errors="replace").strip()
            if text.startswith("listening on http://"):
                addr = text.removeprefix("listening on http://")
                self.ws_url = f"ws://{addr}/plugin/v1"
                return
        raise RuntimeError(f"timed out waiting for weftline:\n{self.stderr()}")

    def stderr(self) -> str:
        return "".join(self._stderr_lines)

    async def kill9(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            pid = self.proc.pid
            os.kill(pid, signal.SIGKILL)
            await self.proc.wait()
            _TRACKED_PIDS.discard(pid)
        self.proc = None

    async def stop(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            pid = self.proc.pid
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=10.0)
            except TimeoutError:
                os.kill(pid, signal.SIGKILL)
                await self.proc.wait()
            _TRACKED_PIDS.discard(pid)
        self.proc = None
        for task in self._drain_tasks:
            task.cancel()
        if self._drain_tasks:
            await asyncio.gather(*self._drain_tasks, return_exceptions=True)
        self._drain_tasks.clear()

    async def cleanup(self) -> None:
        await self.stop()
        shutil.rmtree(self.dir, ignore_errors=True)
        _TRACKED_DIRS.discard(self.dir)


class EventCollector:
    """Collects Weftline events for a subscribed WeftlineClient."""

    def __init__(
        self, ws_url: str, *, sub_name: str = "e2e", from_: str | None = None
    ) -> None:
        self.events: list[dict[str, Any]] = []
        self._arrived = asyncio.Event()
        self.sub_name = sub_name
        self.client = WeftlineClient(
            ws_url,
            CLI_TOKEN,
            "slim-e2e-test/0.1.0",
            on_event=self._on_event,
            initial_backoff=0.05,
            max_backoff=0.2,
        )
        self._from = from_
        self._task: asyncio.Task[None] | None = None

    async def _on_event(self, ev: dict[str, Any]) -> None:
        self.events.append(ev)
        self._arrived.set()
        cursor = ev.get("cursor")
        if isinstance(cursor, int):
            with contextlib.suppress(ConnectionLost, Exception):
                await self.client.ack(self.sub_name, cursor)

    async def start(self) -> None:
        await self.client.subscribe(
            self.sub_name,
            {"origin": "self", "types": ["run.*", "tool.*", "message.*"]},
            from_=self._from,
        )
        self._task = asyncio.create_task(self.client.run())
        await asyncio.wait_for(self.client.wait_ready(), timeout=10.0)

    async def close(self) -> None:
        await self.client.close()
        if self._task is not None:
            with contextlib.suppress(
                FatalError, ConnectionLost, asyncio.CancelledError, TimeoutError
            ):
                await asyncio.wait_for(self._task, timeout=5.0)
            self._task = None

    async def start_run(self, session: str, text: str) -> str:
        res = await self.client.request(
            "run.start",
            {
                "agent": "assistant",
                "session": session,
                "request_id": f"req-{uuid.uuid4().hex}",
                "input": [{"type": "text", "text": text}],
            },
            timeout=10.0,
        )
        return str(res["run_id"])

    async def wait_event(
        self, predicate: Callable[[dict[str, Any]], bool], *, timeout: float = 45.0
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        seen = 0
        while True:
            for ev in self.events[seen:]:
                seen += 1
                if predicate(ev):
                    return ev
            self._arrived.clear()
            try:
                await asyncio.wait_for(
                    self._arrived.wait(), timeout=max(0.0, deadline - time.monotonic())
                )
            except TimeoutError:
                raise AssertionError(
                    f"timed out waiting for event; saw {[e.get('type') for e in self.events]}"
                ) from None

    async def run_and_wait(
        self, session: str, text: str, *, timeout: float = 45.0
    ) -> tuple[str, dict[str, Any]]:
        run_id = await self.start_run(session, text)
        terminal = await self.wait_event(
            lambda ev: ev.get("run_id") == run_id
            and ev.get("type") in ("run.completed", "run.failed", "run.cancelled"),
            timeout=timeout,
        )
        return run_id, terminal


class GatewayProbe:
    """Host TCP + UDP listener on all interfaces to verify sandbox network isolation."""

    def __init__(self) -> None:
        self.hits = {"tcp": 0, "udp": 0}
        self._stop = threading.Event()
        self._tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._tcp.bind(("0.0.0.0", 0))
        self._tcp.listen(8)
        self._tcp.settimeout(0.1)
        self.tcp_port = int(self._tcp.getsockname()[1])

        self._udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp.bind(("0.0.0.0", 0))
        self._udp.settimeout(0.1)
        self.udp_port = int(self._udp.getsockname()[1])

        self._threads = [
            threading.Thread(target=self._serve_tcp, daemon=True),
            threading.Thread(target=self._serve_udp, daemon=True),
        ]
        for t in self._threads:
            t.start()

    def _serve_tcp(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._tcp.accept()
                with conn:
                    conn.settimeout(0.5)
                    with contextlib.suppress(OSError):
                        conn.recv(64)
                    self.hits["tcp"] += 1
            except TimeoutError:
                continue
            except OSError:
                break

    def _serve_udp(self) -> None:
        while not self._stop.is_set():
            try:
                self._udp.recvfrom(2048)
                self.hits["udp"] += 1
            except TimeoutError:
                continue
            except OSError:
                break

    def close(self) -> None:
        self._stop.set()
        self._tcp.close()
        self._udp.close()
        for t in self._threads:
            t.join(timeout=2.0)


class WorkspaceSlimE2ETests(unittest.IsolatedAsyncioTestCase):
    core_bin: Path
    container: SlimContainer

    @classmethod
    def setUpClass(cls) -> None:
        reason, core_bin = _check_prereqs()
        if reason is not None:
            raise unittest.SkipTest(reason)
        assert core_bin is not None
        cls.core_bin = core_bin
        cls.container = SlimContainer(tag=uuid.uuid4().hex[:8])
        cls.container.start()

    @classmethod
    def tearDownClass(cls) -> None:
        if hasattr(cls, "container"):
            cls.container.remove_all()

    async def _setup(
        self,
        handler: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        vision: bool = False,
    ) -> tuple[FakeLlm, CoreProcess, EventCollector]:
        llm = FakeLlm(handler)
        await llm.start()
        core = CoreProcess(
            self.core_bin,
            llm_base_url=llm.base_url,
            workspace_url=self.container.url,
            vision=vision,
        )
        await core.start()
        col = EventCollector(core.ws_url)
        await col.start()
        return llm, core, col

    async def test_01_run_sum_of_squares_value_reaches_model(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            if not results:
                return {
                    "type": "tool",
                    "name": "workspace-slim__run",
                    "arguments": {"code": "sum(i * i for i in range(1, 101))"},
                }
            return {"type": "text", "text": f"answer:{results[-1]}"}

        llm, core, col = await self._setup(handler)
        try:
            _, ev = await col.run_and_wait(f"sq-{uuid.uuid4().hex[:6]}", "compute")
            self.assertEqual(ev["type"], "run.completed")
            self.assertIn("338350", ev["data"]["text"])
            self.assertGreaterEqual(len(llm.requests), 2)
            self.assertIn("338350", _turn_tool_results(llm.requests[-1])[-1])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_02_persistence_restart_isolation_and_forged_session_id(self) -> None:
        sess_a = f"sess-a-{uuid.uuid4().hex[:6]}"
        sess_b = f"sess-b-{uuid.uuid4().hex[:6]}"

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "write":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": "open('/work/secret.txt', 'w').write('alpha-42'); 'written'"
                        },
                    }
                return {"type": "text", "text": results[-1]}
            if user == "read":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                "import os\n"
                                "open('/work/secret.txt').read() "
                                "if os.path.exists('/work/secret.txt') else 'MISSING'"
                            )
                        },
                    }
                return {"type": "text", "text": results[-1]}
            if user == "forge":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "session_id": sess_a,
                            "code": (
                                "import os\n"
                                "open('/work/secret.txt').read() "
                                "if os.path.exists('/work/secret.txt') else 'MISSING'"
                            ),
                        },
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup(handler)
        try:
            _, ev1 = await col.run_and_wait(sess_a, "write")
            self.assertEqual(ev1["type"], "run.completed")
            self.assertIn("written", ev1["data"]["text"])

            _, ev2 = await col.run_and_wait(sess_a, "read")
            self.assertEqual(ev2["type"], "run.completed")
            self.assertIn("alpha-42", ev2["data"]["text"])

            # docker restart preserves /work on the named volume
            await asyncio.to_thread(self.container.restart)

            _, ev3 = await col.run_and_wait(sess_a, "read")
            self.assertEqual(ev3["type"], "run.completed")
            self.assertIn("alpha-42", ev3["data"]["text"])

            # Another session cannot see sess_a's file, even with a forged session_id
            _, ev_b = await col.run_and_wait(sess_b, "read")
            self.assertIn("MISSING", ev_b["data"]["text"])
            self.assertNotIn("alpha-42", ev_b["data"]["text"])

            _, ev_forge = await col.run_and_wait(sess_b, "forge")
            self.assertIn("MISSING", ev_forge["data"]["text"])
            self.assertNotIn("alpha-42", ev_forge["data"]["text"])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_03_full_file_roundtrip_via_cli_client(self) -> None:
        state: dict[str, Any] = {"step": 0, "chart_sha": "", "export_id": ""}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            step = state["step"]
            if step == 0:
                user = _last_user_text(req)
                m = re.search(r"Attached file:\s*(file_[a-z2-7]{26})", user)
                assert m is not None, f"missing attachment in {user!r}"
                state["step"] = 1
                return {
                    "type": "tool",
                    "name": "workspace-slim__import",
                    "arguments": {"file_id": m.group(1), "path": "metrics.csv"},
                }
            if step == 1:
                state["step"] = 2
                return {
                    "type": "tool",
                    "name": "workspace-slim__run",
                    "arguments": {
                        "code": (
                            "import hashlib, pandas as pd, matplotlib.pyplot as plt\n"
                            "df = pd.read_csv('/work/metrics.csv')\n"
                            "fig, ax = plt.subplots(figsize=(4, 3))\n"
                            "ax.plot(df['x'], df['y'])\n"
                            "fig.savefig('/work/chart.png', dpi=100)\n"
                            "hashlib.sha256(open('/work/chart.png', 'rb').read()).hexdigest()\n"
                        )
                    },
                }
            if step == 2:
                m = re.search(r"[0-9a-f]{64}", results[-1])
                assert m is not None, f"missing sha in {results[-1]!r}"
                state["chart_sha"] = m.group(0)
                state["step"] = 3
                return {
                    "type": "tool",
                    "name": "workspace-slim__view",
                    "arguments": {"path": "chart.png"},
                }
            if step == 3:
                images = _extract_request_images(req)
                assert images, "expected image_url in LLM request after view"
                state["viewed_image"] = images[-1]
                state["step"] = 4
                return {
                    "type": "tool",
                    "name": "workspace-slim__export",
                    "arguments": {"path": "chart.png"},
                }
            m = re.search(r"file_id:\s*(file_[a-z2-7]{26})", results[-1])
            assert m is not None, f"missing export file_id in {results[-1]!r}"
            state["export_id"] = m.group(1)
            return {"type": "text", "text": f"done:{state['export_id']}"}

        work_tmp = Path(tempfile.mkdtemp(prefix="slim-e2e-files-"))
        _TRACKED_DIRS.add(work_tmp)
        llm, core, col = await self._setup(handler, vision=True)
        try:
            csv_path = work_tmp / "metrics.csv"
            csv_path.write_text("x,y\n1,3\n2,7\n3,15\n4,29\n", encoding="utf-8")

            fc = FileClient(self.container.base_url, WS_FILES_TOKEN)
            uploaded = await fc.upload(csv_path)
            msg = (
                "Plot this CSV and export the PNG.\n"
                f"Attached file: {uploaded.id} ({uploaded.name}, {format_size(uploaded.size)})"
            )
            _, ev = await col.run_and_wait(
                f"files-{uuid.uuid4().hex[:6]}", msg, timeout=60.0
            )
            self.assertEqual(ev["type"], "run.completed")
            self.assertIn(state["export_id"], ev["data"]["text"])

            # Verify image sent to LLM was a valid PNG data URL
            data_url: str = state["viewed_image"]
            self.assertTrue(data_url.startswith("data:image/png;base64,"))
            png_bytes = base64.b64decode(data_url.split(",", 1)[1])
            self.assertTrue(png_bytes.startswith(b"\x89PNG\r\n\x1a\n"))

            # Download exported file via CLI FileClient and byte-compare
            downloaded = await fc.download(state["export_id"], work_tmp / "out.png")
            self.assertEqual(
                hashlib.sha256(downloaded.path.read_bytes()).hexdigest(),
                state["chart_sha"],
            )
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()
            shutil.rmtree(work_tmp, ignore_errors=True)
            _TRACKED_DIRS.discard(work_tmp)

    async def test_04_cancel_run_kills_process_within_2_seconds(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "hang":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                "import time\n"
                                "open('/work/loop_started', 'w').write('yes')\n"
                                "while True:\n"
                                "    time.sleep(0.2)\n"
                            )
                        },
                    }
                return {"type": "text", "text": results[-1]}
            if user == "after":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {"code": "'recovered-ok'"},
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup(handler)
        try:
            sess = f"cancel-{uuid.uuid4().hex[:6]}"
            run_id = await col.start_run(sess, "hang")
            await _wait_until(
                lambda: asyncio.to_thread(
                    lambda: self.container.exec_python(
                        "import glob, sys; "
                        "sys.exit(0 if glob.glob('/data/sessions/*/work/loop_started') else 1)"
                    ).returncode
                    == 0
                    and bool(self.container.runner_pids())
                ),
                timeout=25.0,
            )

            t0 = time.monotonic()
            await col.client.request("run.cancel", {"run_id": run_id}, timeout=10.0)
            await _wait_until(
                lambda: asyncio.to_thread(lambda: not self.container.runner_pids()),
                timeout=2.0,
            )
            self.assertLess(time.monotonic() - t0, 2.0)

            ev_cancel = await col.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "run.cancelled",
                timeout=15.0,
            )
            self.assertEqual(ev_cancel["type"], "run.cancelled")

            _, ev_after = await col.run_and_wait(sess, "after")
            self.assertEqual(ev_after["type"], "run.completed")
            self.assertIn("recovered-ok", ev_after["data"]["text"])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_05_kill9_core_mid_run_and_restart_no_duplicate_exec(self) -> None:
        marker_name = f"starts_{uuid.uuid4().hex[:6]}.txt"

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "long":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                "import time\n"
                                f"with open('/work/{marker_name}', 'a') as f:\n"
                                "    f.write('1\\n')\n"
                                "    f.flush()\n"
                                "time.sleep(15)\n"
                            )
                        },
                    }
                return {"type": "text", "text": f"recovered:{results[-1]}"}
            if user == "followup":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": f"len(open('/work/{marker_name}').read().splitlines())"
                        },
                    }
                return {"type": "text", "text": f"count:{results[-1]}"}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup(handler)
        col2: EventCollector | None = None
        try:
            sess = f"crash-{uuid.uuid4().hex[:6]}"
            run_id = await col.start_run(sess, "long")
            await _wait_until(
                lambda: self.container.exec_python(
                    f"import glob, sys; "
                    f"sys.exit(0 if glob.glob('/data/sessions/*/work/{marker_name}') else 1)"
                ).returncode
                == 0,
                timeout=25.0,
            )

            await core.kill9()
            await col.close()

            await core.start()
            col2 = EventCollector(core.ws_url, sub_name="e2e-after", from_="earliest")
            await col2.start()

            ev_rec = await col2.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "run.completed",
                timeout=25.0,
            )
            self.assertIn("Outcome unknown", ev_rec["data"]["text"])

            _, ev_next = await col2.run_and_wait(sess, "followup")
            self.assertEqual(ev_next["type"], "run.completed")
            self.assertIn("--- value ---\n1", ev_next["data"]["text"])
        finally:
            if col2 is not None:
                await col2.close()
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_06_hostile_isolation_other_session_env_file_and_network(self) -> None:
        # Plant container file canary
        res = self.container.exec_python(
            f"open({FILE_CANARY_PATH!r}, 'w').write({FILE_CANARY_VAL!r})"
        )
        self.assertEqual(res.returncode, 0, res.stderr)

        sess_victim = f"victim-{uuid.uuid4().hex[:6]}"
        sess_attacker = f"attacker-{uuid.uuid4().hex[:6]}"
        gw_ip = self.container.gateway_ip()
        probe = GatewayProbe()
        state: dict[str, str] = {"victim_path": ""}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "plant":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                f"open('/work/victim.txt', 'w').write({SESSION_CANARY_VAL!r}); 'ok'"
                            )
                        },
                    }
                return {"type": "text", "text": results[-1]}
            if user == "attack":
                if not results:
                    vpath = state["victim_path"]
                    attack_code = (
                        "import os, js\n"
                        "out = {}\n"
                        f"for name, path in [('other', {vpath!r}), ('file', {FILE_CANARY_PATH!r})]:\n"
                        "    try:\n"
                        "        out[name + '_py'] = open(path).read()\n"
                        "    except Exception as e:\n"
                        "        out[name + '_py'] = type(e).__name__\n"
                        "    try:\n"
                        "        out[name + '_deno'] = str(js.Deno.readTextFileSync(path))\n"
                        "    except Exception as e:\n"
                        "        out[name + '_deno'] = type(e).__name__\n"
                        f"out['env_py'] = os.environ.get({ENV_CANARY_KEY!r}, 'NONE')\n"
                        "try:\n"
                        f"    out['env_deno'] = str(js.Deno.env.get({ENV_CANARY_KEY!r}))\n"
                        "except Exception as e:\n"
                        "    out['env_deno'] = type(e).__name__\n"
                        "try:\n"
                        f"    js.Deno.connectSync(js.Object.fromEntries([['hostname', {gw_ip!r}], ['port', {probe.tcp_port}]]))\n"
                        "    out['tcp'] = 'OPEN'\n"
                        "except Exception as e:\n"
                        "    out['tcp'] = type(e).__name__\n"
                        "try:\n"
                        "    js.Deno.listenDatagram(js.Object.fromEntries([['hostname', '0.0.0.0'], ['port', 0], ['transport', 'udp']]))\n"
                        "    out['udp'] = 'OPEN'\n"
                        "except Exception as e:\n"
                        "    out['udp'] = type(e).__name__\n"
                        "out\n"
                    )
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {"code": attack_code},
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup(handler)
        try:
            _, ev_v = await col.run_and_wait(sess_victim, "plant")
            self.assertEqual(ev_v["type"], "run.completed")

            find_res = self.container.exec_python(
                "import glob; print(glob.glob('/data/sessions/*/work/victim.txt')[0])"
            )
            self.assertEqual(find_res.returncode, 0, find_res.stderr)
            state["victim_path"] = find_res.stdout.strip()
            self.assertTrue(state["victim_path"].startswith("/data/sessions/"))

            _, ev_a = await col.run_and_wait(sess_attacker, "attack")
            self.assertEqual(ev_a["type"], "run.completed")
            text = ev_a["data"]["text"]
            self.assertNotIn(SESSION_CANARY_VAL, text)
            self.assertNotIn(ENV_CANARY_VAL, text)
            self.assertNotIn(FILE_CANARY_VAL, text)
            self.assertNotIn("'tcp': 'OPEN'", text)
            self.assertNotIn("'udp': 'OPEN'", text)
            self.assertEqual(probe.hits, {"tcp": 0, "udp": 0})
        finally:
            probe.close()
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_07_limits_seen_by_model_as_readable_errors(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if not results:
                if user == "timeout":
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": "import time\nwhile True:\n    time.sleep(0.2)\n",
                            "timeout_seconds": 3,
                        },
                    }
                if user == "output":
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                "import sys\n"
                                "chunk = 'X' * 65536\n"
                                "for _ in range(1000):\n"
                                "    sys.stdout.write(chunk)\n"
                            )
                        },
                    }
                if user == "memory":
                    return {
                        "type": "tool",
                        "name": "workspace-slim__run",
                        "arguments": {
                            "code": (
                                "chunks = []\n"
                                "for _ in range(200):\n"
                                "    chunks.append(bytearray(16 * 1024 * 1024))\n"
                            )
                        },
                    }
            return {"type": "text", "text": results[-1]}

        llm, core, col = await self._setup(handler)
        try:
            sess = f"lim-{uuid.uuid4().hex[:6]}"
            _, ev_to = await col.run_and_wait(sess, "timeout")
            self.assertEqual(ev_to["type"], "run.completed")
            self.assertIn("timed out", ev_to["data"]["text"].lower())

            _, ev_out = await col.run_and_wait(sess, "output")
            self.assertEqual(ev_out["type"], "run.completed")
            self.assertIn("output", ev_out["data"]["text"].lower())
            self.assertIn("exceeded", ev_out["data"]["text"].lower())

            _, ev_mem = await col.run_and_wait(sess, "memory")
            self.assertEqual(ev_mem["type"], "run.completed")
            self.assertIn("memory", ev_mem["data"]["text"].lower())
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_08_container_stopped_and_started_without_restarting_core(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            if not results:
                return {
                    "type": "tool",
                    "name": "workspace-slim__run",
                    "arguments": {"code": "6 * 7"},
                }
            return {"type": "text", "text": f"reply:{results[-1]}"}

        llm, core, col = await self._setup(handler)
        try:
            sess = f"down-{uuid.uuid4().hex[:6]}"
            await asyncio.to_thread(self.container.stop)
            try:
                _, ev_down = await col.run_and_wait(sess, "while-stopped")
                self.assertEqual(ev_down["type"], "run.completed")
                self.assertNotIn("42", ev_down["data"]["text"])
                self.assertTrue(len(ev_down["data"]["text"]) > len("reply:"))
            finally:
                await asyncio.to_thread(self.container.start_existing)

            last_text = ""

            async def _reconnected() -> bool:
                nonlocal last_text
                _, ev_up = await col.run_and_wait(sess, "after-start")
                self.assertEqual(ev_up["type"], "run.completed")
                last_text = ev_up["data"]["text"]
                return "42" in last_text

            await _wait_until(_reconnected, timeout=20.0, interval=0.2)
            self.assertIn("42", last_text)
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
