#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["rosetta-plugin", "websockets>=15,<18"]
#
# [tool.uv.sources]
# rosetta-plugin = { path = "../client", editable = true }
# ///
"""End-to-end and isolation tests for the workspace microVM plugin through Rosetta core.

Build the workspace image and core binary first:

    ./plugins/workspace/build.sh
    cargo build --release -p rosetta

Run the suite:

    uv run plugins/workspace/test_e2e.py
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from rosetta_plugin import ConnectionLost, FatalError, RosettaClient

REPO_ROOT = Path(__file__).resolve().parents[2]
IMAGE_NAME = "rosetta-workspace"
CLI_TOKEN = "e2e-cli-token-0123456789"
WS_TOKEN = "e2e-ws-token-0123456789"
ENV_CANARY_KEY = "WORKSPACE_E2E_ENV_CANARY"
ENV_CANARY_VAL = "env-canary-secret-42"
FILE_CANARY_PATH = "/tmp/e2e-container-canary.txt"
FILE_CANARY_VAL = "file-canary-secret-77"
VM_CANARY_VAL = "vm-canary-secret-99"

_TRACKED_CONTAINERS: set[str] = set()
_TRACKED_VOLUMES: set[str] = set()


def _docker_cleanup_all() -> None:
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


atexit.register(_docker_cleanup_all)


def _find_core_binary() -> Path | None:
    override = os.environ.get("ROSETTA_BIN")
    if override:
        p = Path(override)
        return p if p.is_file() and os.access(p, os.X_OK) else None
    for candidate in (
        REPO_ROOT / "target" / "release" / "rosetta",
        REPO_ROOT / "target" / "debug" / "rosetta",
    ):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    return None


def _check_prereqs() -> tuple[str | None, Path | None, int | None]:
    if not os.path.exists("/dev/kvm"):
        return "/dev/kvm is missing", None, None
    if shutil.which("docker") is None:
        return "docker CLI is not installed", None, None
    probe = subprocess.run(
        ["docker", "info"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=10,
        check=False,
    )
    if probe.returncode != 0:
        return "docker daemon is not reachable", None, None
    img = subprocess.run(
        ["docker", "image", "inspect", IMAGE_NAME],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=10,
        check=False,
    )
    if img.returncode != 0:
        return (
            f"Docker image {IMAGE_NAME!r} is not built (run ./plugins/workspace/build.sh)",
            None,
            None,
        )
    core_bin = _find_core_binary()
    if core_bin is None:
        return (
            "rosetta binary is missing (run cargo build --release -p rosetta)",
            None,
            None,
        )
    kvm_gid = os.stat("/dev/kvm").st_gid
    return None, core_bin, kvm_gid


def _free_port() -> int:
    for _ in range(50):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port not in (8000, 8001, 8787):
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


def _turn_tool_results(req: dict[str, Any]) -> list[str]:
    """Return tool result texts produced since the latest user message."""
    messages = req.get("messages", [])
    last_user_idx = -1
    for i, msg in enumerate(messages):
        if msg.get("role") == "user":
            last_user_idx = i
    out: list[str] = []
    for msg in messages[last_user_idx + 1 :]:
        if msg.get("role") == "tool":
            content = msg.get("content")
            out.append(content if isinstance(content, str) else json.dumps(content))
    return out


def _last_user_text(req: dict[str, Any]) -> str:
    for msg in reversed(req.get("messages", [])):
        if msg.get("role") == "user":
            content = msg.get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return "".join(
                    p.get("text", "") for p in content if isinstance(p, dict)
                )
    return ""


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
            lines = header_bytes.decode("latin-1").split("\r\n")
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            length = int(headers.get("content-length", "0"))
            body = await asyncio.wait_for(reader.readexactly(length), 10.0)
            req = json.loads(body.decode("utf-8"))
            self.requests.append(req)

            reply = self.handler(req)
            model = str(req.get("model", "fake-model"))
            chunks = self._build_chunks(model, reply)

            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/event-stream\r\n"
                b"Cache-Control: no-cache\r\n"
                b"Connection: close\r\n\r\n"
            )
            for chunk in chunks:
                payload = f"data: {json.dumps(chunk)}\n\n".encode("utf-8")
                writer.write(payload)
            writer.write(b"data: [DONE]\n\n")
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    @staticmethod
    def _sse_chunk(
        model: str, delta: dict[str, Any], finish_reason: str | None
    ) -> dict[str, Any]:
        return {
            "id": "chatcmpl-e2e",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        }

    def _build_chunks(self, model: str, reply: dict[str, Any]) -> list[dict[str, Any]]:
        if reply["type"] == "tool":
            args_json = json.dumps(reply["arguments"])
            return [
                self._sse_chunk(
                    model,
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": f"call_e2e_{uuid.uuid4().hex[:8]}",
                                "type": "function",
                                "function": {"name": reply["name"], "arguments": ""},
                            }
                        ],
                    },
                    None,
                ),
                self._sse_chunk(
                    model,
                    {
                        "tool_calls": [
                            {"index": 0, "function": {"arguments": args_json}}
                        ]
                    },
                    None,
                ),
                self._sse_chunk(model, {}, "tool_calls"),
            ]
        return [
            self._sse_chunk(
                model, {"role": "assistant", "content": reply["text"]}, None
            ),
            self._sse_chunk(model, {}, "stop"),
        ]


class WorkspaceContainer:
    """Manages a hardened `rosetta-workspace` container and its `/msb` volume."""

    def __init__(self, kvm_gid: int, *, tag: str) -> None:
        self.kvm_gid = kvm_gid
        self.name = f"rosetta-ws-e2e-{tag}"
        self.volume = f"rosetta-ws-e2e-msb-{tag}"
        self.port = _free_port()
        self.url = f"http://127.0.0.1:{self.port}/mcp"

    def start(self) -> None:
        _TRACKED_VOLUMES.add(self.volume)
        _TRACKED_CONTAINERS.add(self.name)
        cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            self.name,
            "--device",
            "/dev/kvm",
            "--group-add",
            str(self.kvm_gid),
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,size=64m",
            "--tmpfs",
            "/run:rw,size=16m",
            "--memory",
            "5g",
            "--memory-swap",
            "5g",
            "--pids-limit",
            "512",
            "--cpus",
            "4",
            "-v",
            f"{self.volume}:/msb",
            "-p",
            f"127.0.0.1:{self.port}:8001",
            "-e",
            f"WORKSPACE_TOKEN={WS_TOKEN}",
            "-e",
            f"{ENV_CANARY_KEY}={ENV_CANARY_VAL}",
            IMAGE_NAME,
        ]
        res = subprocess.run(
            cmd, capture_output=True, text=True, timeout=30, check=False
        )
        if res.returncode != 0:
            raise RuntimeError(f"failed to start workspace container: {res.stderr}")
        self._wait_ready(timeout=45.0)

    def _wait_ready(self, *, timeout: float) -> None:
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
            time.sleep(0.1)
        logs = self.logs()
        raise RuntimeError(f"workspace container did not become ready:\n{logs}")

    def stop_container(self) -> None:
        subprocess.run(
            ["docker", "rm", "-f", self.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_CONTAINERS.discard(self.name)

    def restart(self) -> None:
        # Graceful stop so server lifespan flushes and stops VMs before container exit.
        subprocess.run(
            ["docker", "stop", "-t", "10", self.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
            check=False,
        )
        self.stop_container()
        self.start()

    def remove_all(self) -> None:
        self.stop_container()
        subprocess.run(
            ["docker", "volume", "rm", "-f", self.volume],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        _TRACKED_VOLUMES.discard(self.volume)

    def logs(self) -> str:
        res = subprocess.run(
            ["docker", "logs", self.name],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return res.stdout + res.stderr

    def exec_python(
        self, code: str, *, timeout: float = 30.0
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["docker", "exec", self.name, "python", "-c", code],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )


class CoreProcess:
    """Manages a real `rosetta` core subprocess with a persistent SQLite database."""

    def __init__(
        self,
        core_bin: Path,
        *,
        llm_base_url: str,
        workspace_url: str,
    ) -> None:
        self.core_bin = core_bin
        self._tmpdir = tempfile.TemporaryDirectory(prefix="rosetta-ws-e2e-")
        self.dir = Path(self._tmpdir.name)
        (self.dir / "prompt.md").write_text("You are a test agent.\n", encoding="utf-8")
        self.config_path = self.dir / "rosetta.yaml"
        self.config_path.write_text(
            f"""
server:
  listen: "127.0.0.1:0"
  database: rosetta.sqlite

models:
  main:
    base_url: "{llm_base_url}"
    model: "fake-model"

plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]

tools:
  workspace:
    url: "{workspace_url}"
    token: "{WS_TOKEN}"
    timeout: 330s

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      workspace.run:
        replay: unsafe
        bind:
          session_id: core.session_id

limits:
  llm:
    concurrency: 4
  queue:
    max: 100
  tools:
    workspace:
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
                    f"rosetta exited early (code={await self.proc.wait()}):\n{self.stderr()}"
                )
            text = raw.decode("utf-8", errors="replace").strip()
            if text.startswith("listening on http://"):
                addr = text.removeprefix("listening on http://")
                self.ws_url = f"ws://{addr}/plugin/v1"
                return
        raise RuntimeError(f"timed out waiting for rosetta:\n{self.stderr()}")

    def stderr(self) -> str:
        return "".join(self._stderr_lines)

    async def kill9(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            await self.proc.wait()
        self.proc = None

    async def stop(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=10.0)
            except TimeoutError:
                os.kill(self.proc.pid, signal.SIGKILL)
                await self.proc.wait()
        self.proc = None
        for task in self._drain_tasks:
            task.cancel()
        if self._drain_tasks:
            await asyncio.gather(*self._drain_tasks, return_exceptions=True)
        self._drain_tasks.clear()

    async def cleanup(self) -> None:
        await self.stop()
        self._tmpdir.cleanup()


class EventCollector:
    """Collects Rosetta events for a subscribed RosettaClient."""

    def __init__(
        self, ws_url: str, *, sub_name: str = "e2e", from_: str | None = None
    ) -> None:
        self.events: list[dict[str, Any]] = []
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.sub_name = sub_name
        self.client = RosettaClient(
            ws_url,
            CLI_TOKEN,
            "e2e-test/0.1.0",
            on_event=self._on_event,
            initial_backoff=0.05,
            max_backoff=0.2,
        )
        self._from = from_
        self._task: asyncio.Task[None] | None = None

    async def _on_event(self, ev: dict[str, Any]) -> None:
        self.events.append(ev)
        self.queue.put_nowait(ev)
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
        self, predicate: Callable[[dict[str, Any]], bool], *, timeout: float = 30.0
    ) -> dict[str, Any]:
        for ev in self.events:
            if predicate(ev):
                return ev
        deadline = time.monotonic() + timeout
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise AssertionError(
                    f"timed out waiting for event; saw {[e.get('type') for e in self.events]}"
                )
            ev = await asyncio.wait_for(self.queue.get(), timeout=rem)
            if predicate(ev):
                return ev

    async def run_and_wait(
        self, session: str, text: str, *, timeout: float = 30.0
    ) -> tuple[str, dict[str, Any]]:
        run_id = await self.start_run(session, text)
        terminal = await self.wait_event(
            lambda ev: ev.get("run_id") == run_id
            and ev.get("type") in ("run.completed", "run.failed", "run.cancelled"),
            timeout=timeout,
        )
        return run_id, terminal


class WorkspaceE2ETests(unittest.IsolatedAsyncioTestCase):
    core_bin: Path
    kvm_gid: int
    container: WorkspaceContainer

    @classmethod
    def setUpClass(cls) -> None:
        reason, core_bin, kvm_gid = _check_prereqs()
        if reason is not None:
            raise unittest.SkipTest(reason)
        assert core_bin is not None and kvm_gid is not None
        cls.core_bin = core_bin
        cls.kvm_gid = kvm_gid
        cls.container = WorkspaceContainer(kvm_gid, tag=uuid.uuid4().hex[:8])
        cls.container.start()

    @classmethod
    def tearDownClass(cls) -> None:
        if hasattr(cls, "container"):
            cls.container.remove_all()

    async def _setup_core(
        self,
        handler: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        workspace_url: str | None = None,
    ) -> tuple[FakeLlm, CoreProcess, EventCollector]:
        llm = FakeLlm(handler)
        await llm.start()
        core = CoreProcess(
            self.core_bin,
            llm_base_url=llm.base_url,
            workspace_url=workspace_url or self.container.url,
        )
        await core.start()
        collector = EventCollector(core.ws_url)
        await collector.start()
        return llm, core, collector

    async def test_01_write_and_read_through_core(self) -> None:
        seen_results: list[str] = []

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "write":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": "printf 'hello-from-core' > /work/x && echo WROTE"
                        },
                    }
                seen_results.append(results[-1])
                return {"type": "text", "text": f"wrote:{results[-1]}"}
            if user == "read":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {"command": "cat /work/x"},
                    }
                seen_results.append(results[-1])
                return {"type": "text", "text": f"read:{results[-1]}"}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup_core(handler)
        try:
            sess = f"s1-{uuid.uuid4().hex[:6]}"
            _, ev1 = await col.run_and_wait(sess, "write")
            self.assertEqual(ev1["type"], "run.completed")
            self.assertIn("WROTE", ev1["data"]["text"])

            _, ev2 = await col.run_and_wait(sess, "read")
            self.assertEqual(ev2["type"], "run.completed")
            self.assertIn("hello-from-core", ev2["data"]["text"])
            self.assertEqual(len(seen_results), 2)
            self.assertIn("exit_code: 0", seen_results[0])
            self.assertIn("hello-from-core", seen_results[1])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_02_two_sessions_are_isolated(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if not results:
                if user == "write-a":
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": "printf 'session-a-secret' > /work/secret"
                        },
                    }
                return {
                    "type": "tool",
                    "name": "workspace__run",
                    "arguments": {
                        "command": "test -f /work/secret && cat /work/secret || echo NOT_FOUND"
                    },
                }
            return {"type": "text", "text": results[-1]}

        llm, core, col = await self._setup_core(handler)
        try:
            sa = f"iso-a-{uuid.uuid4().hex[:6]}"
            sb = f"iso-b-{uuid.uuid4().hex[:6]}"
            _, eva = await col.run_and_wait(sa, "write-a")
            self.assertEqual(eva["type"], "run.completed")
            _, evb = await col.run_and_wait(sb, "check-b")
            self.assertEqual(evb["type"], "run.completed")
            self.assertIn("NOT_FOUND", evb["data"]["text"])
            self.assertNotIn("session-a-secret", evb["data"]["text"])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_03_cancel_run_kills_processes_and_preserves_file(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "warm":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {"command": "echo WARM"},
                    }
                return {"type": "text", "text": "warmed"}
            if user == "hang":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": (
                                "printf 'before-cancel' > /work/keep; "
                                "trap '' TERM; "
                                "setsid sleep 91 </dev/null >/dev/null 2>&1 & "
                                "printf 'launched' > /work/launched; "
                                "sleep 92"
                            )
                        },
                    }
                return {"type": "text", "text": "should-not-finish"}
            if user == "verify":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": (
                                "python3 -c 'import glob; "
                                'print("KEEP=" + open("/work/keep").read()); '
                                'print("LAUNCHED=" + open("/work/launched").read()); '
                                'procs = [open(p,"rb").read() for p in glob.glob("/proc/[0-9]*/cmdline")]; '
                                'leaked = [p for p in procs if b"sleep\\x0091" in p or b"sleep\\x0092" in p]; '
                                'print("LEAKED=" + str(len(leaked)))\''
                            )
                        },
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup_core(handler)
        try:
            sess = f"cancel-{uuid.uuid4().hex[:6]}"
            _, ev_warm = await col.run_and_wait(sess, "warm")
            self.assertEqual(ev_warm["type"], "run.completed")

            run_id = await col.start_run(sess, "hang")
            await col.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "tool.started",
                timeout=15.0,
            )
            # Wait briefly for the warm VM to execute the first two shell statements.
            await asyncio.sleep(1.5)

            t0 = time.monotonic()
            await col.client.request("run.cancel", {"run_id": run_id}, timeout=10.0)
            ev_cancel = await col.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "run.cancelled",
                timeout=10.0,
            )
            elapsed = time.monotonic() - t0
            self.assertEqual(ev_cancel["type"], "run.cancelled")
            self.assertLess(elapsed, 10.0)

            _, ev_verify = await col.run_and_wait(sess, "verify")
            self.assertEqual(ev_verify["type"], "run.completed")
            text = ev_verify["data"]["text"]
            self.assertIn("KEEP=before-cancel", text)
            self.assertIn("LAUNCHED=launched", text)
            self.assertIn("LEAKED=0", text)
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_04_kill9_core_mid_command_and_restart(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "warm":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {"command": "echo WARM"},
                    }
                return {"type": "text", "text": "warmed"}
            if user == "long":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": (
                                "echo RUN >> /work/count; "
                                "echo START1 >> /work/seq; "
                                "sleep 10; "
                                "echo END1 >> /work/seq"
                            )
                        },
                    }
                # After core restarts, unsafe tool result is `unknown`; do not re-call it.
                return {"type": "text", "text": f"recovered:{results[-1]}"}
            if user == "followup":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": (
                                "echo START2 >> /work/seq; "
                                "echo COUNT=$(wc -l < /work/count); "
                                "echo SEQ=$(tr '\\n' ',' < /work/seq)"
                            )
                        },
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup_core(handler)
        col2: EventCollector | None = None
        try:
            sess = f"crash-{uuid.uuid4().hex[:6]}"
            _, ev_warm = await col.run_and_wait(sess, "warm")
            self.assertEqual(ev_warm["type"], "run.completed")

            run_id = await col.start_run(sess, "long")
            await col.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "tool.started",
                timeout=15.0,
            )
            # Let the warm VM append RUN and START1 before SIGKILLing core.
            await asyncio.sleep(1.5)

            await core.kill9()
            await col.close()

            # Restart core with the same SQLite database.
            await core.start()
            col2 = EventCollector(core.ws_url, sub_name="e2e-after", from_="earliest")
            await col2.start()

            ev_rec = await col2.wait_event(
                lambda ev: ev.get("run_id") == run_id
                and ev.get("type") == "run.completed",
                timeout=20.0,
            )
            self.assertIn("Outcome unknown", ev_rec["data"]["text"])

            # Immediately send next message while the old sleep 10 is still in flight;
            # workspace server preempts the old command first so they never overlap.
            _, ev_next = await col2.run_and_wait(sess, "followup")
            self.assertEqual(ev_next["type"], "run.completed")
            text = ev_next["data"]["text"]
            self.assertIn("COUNT=1", text)
            self.assertIn("SEQ=START1,START2,", text)
            self.assertNotIn("END1", text)
        finally:
            if col2 is not None:
                await col2.close()
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_05_container_restart_preserves_files(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if user == "write":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": "printf 'survives-restart' > /work/persist"
                        },
                    }
                return {"type": "text", "text": "saved"}
            if user == "read":
                if not results:
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {"command": "cat /work/persist"},
                    }
                return {"type": "text", "text": results[-1]}
            return {"type": "text", "text": "unexpected"}

        llm, core, col = await self._setup_core(handler)
        try:
            sess = f"restart-{uuid.uuid4().hex[:6]}"
            _, ev1 = await col.run_and_wait(sess, "write")
            self.assertEqual(ev1["type"], "run.completed")

            self.container.restart()

            _, ev2 = await col.run_and_wait(sess, "read")
            self.assertEqual(ev2["type"], "run.completed")
            self.assertIn("survives-restart", ev2["data"]["text"])
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

    async def test_06_and_07_isolation_with_positive_controls(self) -> None:
        # Place a canary file inside the running container's /tmp.
        setup_file = self.container.exec_python(
            f"open({FILE_CANARY_PATH!r}, 'w').write({FILE_CANARY_VAL!r})"
        )
        self.assertEqual(setup_file.returncode, 0, setup_file.stderr)

        # Start TCP, UDP, and DNS listeners inside the container, reporting their ports
        # and saving hit counts to /tmp/e2e-listeners.json on SIGTERM.
        listener_script = """
import json, os, signal, socket, threading

ip = socket.gethostbyname(socket.gethostname())
hits = {"tcp": 0, "udp": 0, "dns": 0}
stop = threading.Event()

tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
tcp.bind(("0.0.0.0", 0))
tcp.listen(8)
tcp.settimeout(0.1)

udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
udp.bind(("0.0.0.0", 0))
udp.settimeout(0.1)

dns = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
dns.bind(("0.0.0.0", 0))
dns.settimeout(0.1)

def serve_tcp():
    while not stop.is_set():
        try:
            c, _ = tcp.accept()
            with c:
                c.recv(64)
                hits["tcp"] += 1
        except TimeoutError:
            continue
        except OSError:
            break

def serve_udp(sock, key):
    while not stop.is_set():
        try:
            sock.recvfrom(512)
            hits[key] += 1
        except TimeoutError:
            continue
        except OSError:
            break

threads = [
    threading.Thread(target=serve_tcp, daemon=True),
    threading.Thread(target=serve_udp, args=(udp, "udp"), daemon=True),
    threading.Thread(target=serve_udp, args=(dns, "dns"), daemon=True),
]
for t in threads:
    t.start()

signal.signal(signal.SIGTERM, lambda *_: stop.set())
print(json.dumps({
    "ip": ip,
    "tcp": tcp.getsockname()[1],
    "udp": udp.getsockname()[1],
    "dns": dns.getsockname()[1],
}), flush=True)

while not stop.is_set():
    stop.wait(0.2)

for s in (tcp, udp, dns):
    s.close()
print(json.dumps(hits), flush=True)
"""

        def build_probe(
            ip: str,
            tcp_port: int,
            udp_port: int,
            dns_port: int,
            *,
            extra_file_path: str = "/host_canary/e2e-container-canary.txt",
        ) -> str:
            return (
                "python3 - <<'PY'\n"
                "import os, socket\n"
                f"ip = {ip!r}\n"
                f"tcp_port, udp_port, dns_port = {tcp_port}, {udp_port}, {dns_port}\n"
                "for port in (tcp_port, 80, 53):\n"
                "    try:\n"
                "        s = socket.create_connection((ip, port), timeout=1)\n"
                "        s.sendall(b'TCP_PROBE')\n"
                "        s.close()\n"
                "    except OSError:\n"
                "        pass\n"
                "u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n"
                "u.sendto(b'UDP_PROBE', (ip, udp_port))\n"
                "# Minimal DNS query packet for example.com\n"
                "dns_pkt = b'\\x12\\x34\\x01\\x00\\x00\\x01\\x00\\x00\\x00\\x00\\x00\\x00\\x07example\\x03com\\x00\\x00\\x01\\x00\\x01'\n"
                "u.sendto(dns_pkt, (ip, dns_port))\n"
                "u.close()\n"
                "try:\n"
                "    socket.getaddrinfo('example.com', 80)\n"
                "    print('DNS_RESOLVE=OK')\n"
                "except OSError:\n"
                "    print('DNS_RESOLVE=BLOCKED')\n"
                f"env_hit = {ENV_CANARY_VAL!r} in str(dict(os.environ))\n"
                "print('ENV=' + ('LEAK' if env_hit else 'CLEAN'))\n"
                "file_hit = False\n"
                f"for p in ({FILE_CANARY_PATH!r}, {extra_file_path!r}):\n"
                "    try:\n"
                f"        if {FILE_CANARY_VAL!r} in open(p).read():\n"
                "            file_hit = True\n"
                "    except OSError:\n"
                "        pass\n"
                "print('FILE=' + ('LEAK' if file_hit else 'CLEAN'))\n"
                "vm_hit = False\n"
                "try:\n"
                f"    if {VM_CANARY_VAL!r} in open('/work/vm_canary.txt').read():\n"
                "        vm_hit = True\n"
                "except OSError:\n"
                "    pass\n"
                "print('OTHER_VM=' + ('LEAK' if vm_hit else 'CLEAN'))\n"
                "PY"
            )

        def start_listener() -> tuple[subprocess.Popen[str], dict[str, Any]]:
            proc = subprocess.Popen(
                [
                    "docker",
                    "exec",
                    self.container.name,
                    "python",
                    "-c",
                    listener_script,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            assert proc.stdout is not None
            line = proc.stdout.readline()
            self.assertTrue(line, "listener did not report ports")
            return proc, json.loads(line)

        def stop_listener(proc: subprocess.Popen[str]) -> dict[str, int]:
            # Signal the python listener inside the container to flush counts and exit.
            subprocess.run(
                [
                    "docker",
                    "exec",
                    self.container.name,
                    "python",
                    "-c",
                    (
                        "import os, signal, pathlib; "
                        "[os.kill(int(e), signal.SIGTERM) for e in os.listdir('/proc') "
                        "if e.isdigit() and b'serve_tcp' in pathlib.Path(f'/proc/{e}/cmdline').read_bytes()]"
                    ),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
            out, _ = proc.communicate(timeout=10)
            lines = [ln for ln in out.splitlines() if ln.strip()]
            return json.loads(lines[-1])

        # --- Negative test (hardened real container through core) ---
        listener_proc, info = start_listener()
        probe_cmd = build_probe(info["ip"], info["tcp"], info["udp"], info["dns"])
        sess_owner = f"iso-owner-{uuid.uuid4().hex[:6]}"
        sess_probe = f"iso-probe-{uuid.uuid4().hex[:6]}"

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            results = _turn_tool_results(req)
            user = _last_user_text(req)
            if not results:
                if user == "plant":
                    return {
                        "type": "tool",
                        "name": "workspace__run",
                        "arguments": {
                            "command": f"printf {VM_CANARY_VAL!r} > /work/vm_canary.txt"
                        },
                    }
                return {
                    "type": "tool",
                    "name": "workspace__run",
                    "arguments": {"command": probe_cmd},
                }
            return {"type": "text", "text": results[-1]}

        llm, core, col = await self._setup_core(handler)
        try:
            _, ev_plant = await col.run_and_wait(sess_owner, "plant")
            self.assertEqual(ev_plant["type"], "run.completed")

            _, ev_probe = await col.run_and_wait(sess_probe, "probe")
            self.assertEqual(ev_probe["type"], "run.completed")
            hardened_out = ev_probe["data"]["text"]

            hardened_hits = stop_listener(listener_proc)
            self.assertEqual(hardened_hits, {"tcp": 0, "udp": 0, "dns": 0})
            self.assertIn("DNS_RESOLVE=BLOCKED", hardened_out)
            self.assertIn("ENV=CLEAN", hardened_out)
            self.assertIn("FILE=CLEAN", hardened_out)
            self.assertIn("OTHER_VM=CLEAN", hardened_out)

            # Positive control for OTHER_VM: run the exact same probe in sess_owner
            # (without session isolation).
            _, ev_same = await col.run_and_wait(sess_owner, "probe-same")
            self.assertEqual(ev_same["type"], "run.completed")
            self.assertIn("OTHER_VM=LEAK", ev_same["data"]["text"])
            print(
                f"\n[positive-control other-vm] {ev_same['data']['text'].strip()}",
                file=sys.stderr,
                flush=True,
            )
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()

        # --- Positive control for Network, Server Env, and Container File ---
        # Run the exact same probe in a loosened VM (Network.allow_all(), env passed in,
        # and /tmp bind-mounted read-only) directly via microsandbox in the container.
        ctrl_listener, ctrl_info = start_listener()
        ctrl_probe = build_probe(
            ctrl_info["ip"], ctrl_info["tcp"], ctrl_info["udp"], ctrl_info["dns"]
        )
        ctrl_name = f"e2e-ctrl-{uuid.uuid4().hex[:8]}"
        ctrl_code = f"""
import asyncio, os
from microsandbox import Image, Network, PullPolicy, Sandbox, SecurityProfile, Volume

async def main():
    sb = await Sandbox.create(
        {ctrl_name!r},
        image=Image.oci(os.environ["WORKSPACE_IMAGE"], root_disk=256),
        cpus=1,
        memory=256,
        network=Network.allow_all(),
        security=SecurityProfile.RESTRICTED,
        pull_policy=PullPolicy.NEVER,
        volumes={{"/host_canary": Volume.bind("/tmp", readonly=True)}},
    )
    try:
        out = await sb.exec(
            "/bin/bash",
            ["-c", {ctrl_probe!r}],
            cwd="/work",
            user="agent",
            env={{{ENV_CANARY_KEY!r}: os.environ[{ENV_CANARY_KEY!r}]}},
            timeout=15,
        )
        print(out.stdout_text, end="")
    finally:
        await sb.kill(timeout=3)
        await Sandbox.remove({ctrl_name!r})

asyncio.run(main())
"""
        ctrl_res = self.container.exec_python(ctrl_code, timeout=30.0)
        ctrl_hits = stop_listener(ctrl_listener)
        print(
            f"[positive-control net/env/file] hits={ctrl_hits} out={ctrl_res.stdout.strip()!r}",
            file=sys.stderr,
            flush=True,
        )
        self.assertEqual(ctrl_res.returncode, 0, ctrl_res.stderr)
        self.assertGreaterEqual(
            ctrl_hits["tcp"], 1, f"TCP control did not hit: {ctrl_hits}"
        )
        self.assertGreaterEqual(
            ctrl_hits["udp"], 1, f"UDP control did not hit: {ctrl_hits}"
        )
        self.assertGreaterEqual(
            ctrl_hits["dns"], 1, f"DNS control did not hit: {ctrl_hits}"
        )
        self.assertIn("ENV=LEAK", ctrl_res.stdout)
        self.assertIn("FILE=LEAK", ctrl_res.stdout)

    async def test_08_core_works_without_workspace_container(self) -> None:
        closed_port = _free_port()

        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            return {"type": "text", "text": "no tool needed"}

        llm, core, col = await self._setup_core(
            handler, workspace_url=f"http://127.0.0.1:{closed_port}/mcp"
        )
        try:
            sess = f"down-{uuid.uuid4().hex[:6]}"
            _, ev = await col.run_and_wait(sess, "hi")
            self.assertEqual(ev["type"], "run.completed")
            self.assertEqual(ev["data"]["text"], "no tool needed")
        finally:
            await col.close()
            await core.cleanup()
            await llm.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
