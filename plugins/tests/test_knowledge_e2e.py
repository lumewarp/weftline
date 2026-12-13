#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""End-to-end tests for skills + context plugins with the real Weftline core.

    uv run plugins/tests/test_knowledge_e2e.py

Uses WEFTLINE_BIN if set, otherwise target/debug/weftline. Skips cleanly if the
binary is missing.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import signal
import socket
import tempfile
import unittest
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from weftline_plugin import ConnectionLost, FatalError, WeftlineClient

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS_SCRIPT = REPO_ROOT / "plugins" / "skills" / "skills.py"
CONTEXT_SCRIPT = REPO_ROOT / "plugins" / "context" / "context.py"
FORBIDDEN_PORTS = {8787, 8000, 8001, 8002}
CLI_TOKEN = "e2e-cli-token-0123456789"
CONTEXT_TOKEN = "e2e-context-token-0123456789"


def find_core_binary() -> Path | None:
    override = os.environ.get("WEFTLINE_BIN")
    if override:
        p = Path(override)
        return p if p.is_file() and os.access(p, os.X_OK) else None
    default = REPO_ROOT / "target" / "debug" / "weftline"
    return default if default.is_file() and os.access(default, os.X_OK) else None


def free_port() -> int:
    for _ in range(50):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            port = int(sock.getsockname()[1])
        if port not in FORBIDDEN_PORTS:
            return port
    raise RuntimeError("could not allocate an allowed free port")


def async_test(timeout: float = 60) -> Callable:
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


def write_skill(root: Path, name: str, description: str, body: str) -> None:
    folder = root / name
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: {description}\n---\n\n{body}\n",
        encoding="utf-8",
    )


def write_user(context_dir: Path, user: str, text: str) -> None:
    folder = context_dir / "users" / "cli" / user
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "USER.md").write_text(text, encoding="utf-8")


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
                writer.write(f"data: {json.dumps(chunk)}\n\n".encode())
            writer.write(b"data: [DONE]\n\n")
            await writer.drain()
        except (OSError, asyncio.IncompleteReadError, TimeoutError, ValueError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()

    @staticmethod
    def _chunk(
        model: str, delta: dict[str, Any], finish_reason: str | None
    ) -> dict[str, Any]:
        return {
            "id": "chatcmpl-knowledge-e2e",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
        }

    def _build_chunks(self, model: str, reply: dict[str, Any]) -> list[dict[str, Any]]:
        if reply["type"] == "tool":
            return [
                self._chunk(
                    model,
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": f"call_{uuid.uuid4().hex[:8]}",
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
                            {
                                "index": 0,
                                "function": {
                                    "arguments": json.dumps(reply["arguments"])
                                },
                            }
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


async def stop_process(proc: asyncio.subprocess.Process | None) -> None:
    if proc is None or proc.returncode is not None:
        return
    with contextlib.suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGTERM)
    try:
        await asyncio.wait_for(proc.wait(), 10)
    except TimeoutError:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        await proc.wait()


class SkillsProcess:
    def __init__(self, skills_dir: Path) -> None:
        self.skills_dir = skills_dir
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}/mcp"
        self.proc: asyncio.subprocess.Process | None = None
        self.stderr_lines: list[str] = []
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        env = os.environ.copy()
        env["SKILLS_DIR"] = str(self.skills_dir)
        env["SKILLS_PORT"] = str(self.port)
        self.proc = await asyncio.create_subprocess_exec(
            "uv",
            "run",
            str(SKILLS_SCRIPT),
            cwd=str(REPO_ROOT),
            env=env,
            start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ready = asyncio.Event()

        async def drain() -> None:
            assert self.proc is not None and self.proc.stderr is not None
            while raw := await self.proc.stderr.readline():
                line = raw.decode(errors="replace")
                self.stderr_lines.append(line)
                if self.url in line:
                    ready.set()

        self._task = asyncio.create_task(drain())
        await asyncio.wait_for(ready.wait(), 30)
        while True:
            try:
                _r, w = await asyncio.open_connection("127.0.0.1", self.port)
                w.close()
                await w.wait_closed()
                return
            except OSError:
                await asyncio.sleep(0.05)

    async def stop(self) -> None:
        await stop_process(self.proc)
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(self._task, 5)


class ContextProcess:
    def __init__(self, context_dir: Path, ws_url: str) -> None:
        self.context_dir = context_dir
        self.ws_url = ws_url
        self.proc: asyncio.subprocess.Process | None = None
        self.stderr_lines: list[str] = []
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        env = os.environ.copy()
        env["CONTEXT_PLUGIN_TOKEN"] = CONTEXT_TOKEN
        env["CONTEXT_DIR"] = str(self.context_dir)
        env["WEFTLINE_URL"] = self.ws_url
        self.proc = await asyncio.create_subprocess_exec(
            "uv",
            "run",
            str(CONTEXT_SCRIPT),
            cwd=str(REPO_ROOT),
            env=env,
            start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ready = asyncio.Event()

        async def drain() -> None:
            assert self.proc is not None and self.proc.stderr is not None
            while raw := await self.proc.stderr.readline():
                line = raw.decode(errors="replace")
                self.stderr_lines.append(line)
                if "reading SOUL.md and USER.md" in line:
                    ready.set()

        self._task = asyncio.create_task(drain())
        await asyncio.wait_for(ready.wait(), 30)

    async def kill_now(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.proc.pid, signal.SIGKILL)
            await self.proc.wait()
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(self._task, 5)

    async def stop(self) -> None:
        await stop_process(self.proc)
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(self._task, 5)


class CoreProcess:
    def __init__(
        self,
        core_bin: Path,
        work_dir: Path,
        *,
        llm_base_url: str,
        skills_url: str,
        hook_timeout: str = "5s",
    ) -> None:
        self.core_bin = core_bin
        self.work_dir = work_dir
        self.prompt_text = "AGENT_PROMPT_MARKER: You are an assistant."
        (work_dir / "prompt.md").write_text(self.prompt_text + "\n", encoding="utf-8")
        self.config_path = work_dir / "weftline.yaml"
        self.config_path.write_text(
            f"""
server:
  listen: "127.0.0.1:0"
  database: weftline.sqlite

models:
  main:
    base_url: "{llm_base_url}"
    model: "fake-model"

plugins:
  cli:
    token: "{CLI_TOKEN}"
    allow: [trigger, subscribe]
    agents: [assistant]
  context:
    token: "{CONTEXT_TOKEN}"
    allow: ["hook:run.before"]
    agents: []
    context: [cli.user_id]

tools:
  skills:
    url: "{skills_url}"

agents:
  assistant:
    model: main
    prompt: prompt.md
    tools:
      skills.view:
        replay: safe
    hooks:
      - plugin: context
        point: run.before
        mode: mutate
        timeout: {hook_timeout}

limits:
  llm:
    concurrency: 4
  queue:
    max: 100
""".lstrip(),
            encoding="utf-8",
        )
        self.proc: asyncio.subprocess.Process | None = None
        self.ws_url = ""
        self.stderr_lines: list[str] = []
        self.skills_connected = asyncio.Event()
        self.skills_refreshed: asyncio.Queue[str] = asyncio.Queue()
        self.context_connected = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        env = os.environ.copy()
        env["RUST_LOG"] = "info,weftline=debug,rmcp=off"
        self.proc = await asyncio.create_subprocess_exec(
            str(self.core_bin),
            "--config",
            str(self.config_path),
            cwd=str(self.work_dir),
            env=env,
            start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert self.proc.stdout is not None and self.proc.stderr is not None

        async def drain_stderr() -> None:
            assert self.proc is not None and self.proc.stderr is not None
            while raw := await self.proc.stderr.readline():
                line = raw.decode(errors="replace")
                self.stderr_lines.append(line)
                if "connected to MCP tool server" in line and "skills" in line:
                    self.skills_connected.set()
                if "refreshed MCP tool list" in line and "skills" in line:
                    self.skills_refreshed.put_nowait(line)
                if "plugin" in line and "context" in line and "initialized" in line:
                    self.context_connected.set()

        self._task = asyncio.create_task(drain_stderr())

        async def wait_listening() -> None:
            assert self.proc is not None and self.proc.stdout is not None
            while raw := await self.proc.stdout.readline():
                text = raw.decode(errors="replace").strip()
                if m := re.search(r"listening on http://(127\.0\.0\.1:\d+)", text):
                    self.ws_url = f"ws://{m.group(1)}/plugin/v1"
                    return
            raise RuntimeError(
                f"weftline exited early ({await self.proc.wait()}):\n{''.join(self.stderr_lines)}"
            )

        await asyncio.wait_for(wait_listening(), 20)

    async def stop(self) -> None:
        await stop_process(self.proc)
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError, TimeoutError):
                await asyncio.wait_for(self._task, 5)


class TestClient:
    """Thin WeftlineClient wrapper for triggering runs and waiting for completion."""

    def __init__(self, ws_url: str) -> None:
        self._done: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._client = WeftlineClient(
            ws_url,
            CLI_TOKEN,
            "cli-e2e/0.1.0",
            on_event=self._on_event,
            initial_backoff=0.05,
            max_backoff=0.2,
        )
        self._task: asyncio.Task[None] | None = None

    async def _on_event(self, event: dict[str, Any]) -> None:
        cursor = event.get("cursor")
        if isinstance(cursor, int):
            await self._client.ack("e2e", cursor)
        if event.get("type") in ("run.completed", "run.failed", "run.cancelled"):
            fut = self._done.get(event.get("run_id", ""))
            if fut is not None and not fut.done():
                fut.set_result(event)

    async def start(self) -> None:
        await self._client.subscribe(
            "e2e",
            {
                "origin": "self",
                "types": ["run.completed", "run.failed", "run.cancelled"],
            },
        )
        self._task = asyncio.create_task(self._client.run())
        await asyncio.wait_for(self._client.wait_ready(), 10)

    async def run_prompt(
        self, text: str, *, session: str = "s1", user_id: str | None = None
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "agent": "assistant",
            "session": session,
            "request_id": uuid.uuid4().hex,
            "input": [{"type": "text", "text": text}],
        }
        if user_id is not None:
            params["context"] = {"user_id": user_id}
        res = await self._client.request("run.start", params)
        run_id = res["run_id"]
        fut = self._done.setdefault(run_id, asyncio.get_running_loop().create_future())
        return await asyncio.wait_for(fut, 25)

    async def stop(self) -> None:
        await self._client.close()
        if self._task is not None:
            with contextlib.suppress(
                FatalError, ConnectionLost, asyncio.CancelledError, TimeoutError
            ):
                await asyncio.wait_for(self._task, 5)


def system_content(req: dict[str, Any]) -> str:
    return "\n".join(
        str(m.get("content", ""))
        for m in req.get("messages", [])
        if m.get("role") == "system"
    )


def all_user_contents(req: dict[str, Any]) -> list[str]:
    return [
        str(m.get("content", ""))
        for m in req.get("messages", [])
        if m.get("role") == "user"
    ]


def tool_descriptions(req: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for tool in req.get("tools", []):
        fn = tool.get("function", {})
        if isinstance(fn, dict) and "name" in fn:
            out[str(fn["name"])] = str(fn.get("description", ""))
    return out


def tool_messages(req: dict[str, Any]) -> list[str]:
    return [
        str(m.get("content", ""))
        for m in req.get("messages", [])
        if m.get("role") == "tool"
    ]


CORE_BIN = find_core_binary()


@unittest.skipIf(
    CORE_BIN is None,
    "weftline binary not found (build target/debug/weftline or set WEFTLINE_BIN)",
)
class KnowledgeE2ETests(unittest.TestCase):
    @async_test(60)
    async def test_soul_user_skills_live_updates_and_isolation(self) -> None:
        assert CORE_BIN is not None
        with tempfile.TemporaryDirectory(prefix="weftline-know-e2e-") as tmp:
            base = Path(tmp)
            skills_dir = base / "skills"
            context_dir = base / "context"
            core_dir = base / "core"
            skills_dir.mkdir()
            context_dir.mkdir()
            core_dir.mkdir()

            (context_dir / "SOUL.md").write_text(
                "SOUL_V1: Be calm and direct.", encoding="utf-8"
            )
            write_user(context_dir, "alice", "ALICE_SECRET_PREF: likes tea.")
            write_user(context_dir, "bob", "BOB_SECRET_PREF: likes coffee.")
            write_skill(
                skills_dir,
                "alpha-skill",
                "Alpha test skill description.",
                "ALPHA_FULL_BODY: step 1, step 2.",
            )

            def handle_llm(req: dict[str, Any]) -> dict[str, Any]:
                last_user = all_user_contents(req)[-1]
                if "CALL_SKILL_ALPHA" in last_user and not tool_messages(req):
                    return {
                        "type": "tool",
                        "name": "skills__view",
                        "arguments": {"name": "alpha-skill"},
                    }
                return {"type": "text", "text": "ok"}

            llm = FakeLlm(handle_llm)
            skills = SkillsProcess(skills_dir)
            await llm.start()
            await skills.start()
            core = CoreProcess(
                CORE_BIN, core_dir, llm_base_url=llm.base_url, skills_url=skills.url
            )
            context_proc: ContextProcess | None = None
            client: TestClient | None = None
            try:
                await core.start()
                await asyncio.wait_for(core.skills_connected.wait(), 15)
                context_proc = ContextProcess(context_dir, core.ws_url)
                await context_proc.start()

                client = TestClient(core.ws_url)
                await client.start()

                # 1. Verify SOUL in system after prompt, USER in background (not system),
                #    skills catalog in skills__view description, and skills__view tool call.
                ev = await client.run_prompt(
                    "CALL_SKILL_ALPHA", session="shared", user_id="alice"
                )
                self.assertEqual(ev["type"], "run.completed")
                self.assertGreaterEqual(len(llm.requests), 2)

                req1, req2 = llm.requests[0], llm.requests[1]
                sys1 = system_content(req1)
                self.assertIn(core.prompt_text, sys1)
                self.assertIn("SOUL_V1: Be calm and direct.", sys1)
                self.assertLess(
                    sys1.index(core.prompt_text), sys1.index("SOUL_V1: Be calm")
                )
                self.assertNotIn("ALICE_SECRET_PREF", sys1)

                user1 = all_user_contents(req1)[-1]
                self.assertIn("<background>", user1)
                self.assertIn("ALICE_SECRET_PREF: likes tea.", user1)
                self.assertNotIn("BOB_SECRET_PREF", user1)

                tools1 = tool_descriptions(req1)
                self.assertIn("skills__view", tools1)
                self.assertIn(
                    "- alpha-skill: Alpha test skill description.",
                    tools1["skills__view"],
                )

                # Next request carries the full skill text returned by skills__view
                tmsgs2 = tool_messages(req2)
                self.assertTrue(
                    any("ALPHA_FULL_BODY: step 1, step 2." in m for m in tmsgs2),
                    f"expected full skill text in {tmsgs2!r}",
                )

                # 2. Same session, different user (bob): must NOT see alice's USER.md
                #    even through conversation history!
                before_bob = len(llm.requests)
                ev_bob = await client.run_prompt(
                    "hello from bob", session="shared", user_id="bob"
                )
                self.assertEqual(ev_bob["type"], "run.completed")
                req_bob = llm.requests[before_bob]
                all_bob_text = json.dumps(req_bob["messages"])
                self.assertIn("BOB_SECRET_PREF: likes coffee.", all_bob_text)
                self.assertNotIn("ALICE_SECRET_PREF", all_bob_text)
                self.assertNotIn("BOB_SECRET_PREF", system_content(req_bob))

                # 3. Different session, alice again: must NOT see bob's USER.md
                before_alice2 = len(llm.requests)
                ev_a2 = await client.run_prompt(
                    "hello from alice in s2", session="other", user_id="alice"
                )
                self.assertEqual(ev_a2["type"], "run.completed")
                req_a2 = llm.requests[before_alice2]
                all_a2_text = json.dumps(req_a2["messages"])
                self.assertIn("ALICE_SECRET_PREF: likes tea.", all_a2_text)
                self.assertNotIn("BOB_SECRET_PREF", all_a2_text)

                # 4. Edit SOUL.md and add a new skill while core runs
                (context_dir / "SOUL.md").write_text(
                    "SOUL_V2: Updated tone.", encoding="utf-8"
                )
                write_skill(
                    skills_dir,
                    "beta-skill",
                    "Added live while core runs.",
                    "BETA_BODY",
                )
                await asyncio.wait_for(core.skills_refreshed.get(), 15)

                before_live = len(llm.requests)
                ev_live = await client.run_prompt(
                    "check live updates", session="s3", user_id="alice"
                )
                self.assertEqual(ev_live["type"], "run.completed")
                req_live = llm.requests[before_live]
                self.assertIn("SOUL_V2: Updated tone.", system_content(req_live))
                self.assertNotIn("SOUL_V1", system_content(req_live))
                self.assertIn(
                    "- beta-skill: Added live while core runs.",
                    tool_descriptions(req_live)["skills__view"],
                )
            finally:
                if client is not None:
                    await client.stop()
                if context_proc is not None:
                    await context_proc.stop()
                await core.stop()
                await skills.stop()
                await llm.stop()

    @async_test(45)
    async def test_both_plugins_stopped_run_still_completes(self) -> None:
        assert CORE_BIN is not None
        with tempfile.TemporaryDirectory(prefix="weftline-know-offline-") as tmp:
            core_dir = Path(tmp) / "core"
            core_dir.mkdir()
            unused_skills_port = free_port()

            llm = FakeLlm(lambda _req: {"type": "text", "text": "completed offline"})
            await llm.start()
            core = CoreProcess(
                CORE_BIN,
                core_dir,
                llm_base_url=llm.base_url,
                skills_url=f"http://127.0.0.1:{unused_skills_port}/mcp",
                hook_timeout="1s",
            )
            client: TestClient | None = None
            try:
                await core.start()
                client = TestClient(core.ws_url)
                await client.start()

                ev = await client.run_prompt(
                    "hi without plugins", session="offline", user_id="alice"
                )
                self.assertEqual(ev["type"], "run.completed")
                self.assertEqual(len(llm.requests), 1)
                self.assertIn(core.prompt_text, system_content(llm.requests[0]))
                self.assertNotIn("skills__view", tool_descriptions(llm.requests[0]))
            finally:
                if client is not None:
                    await client.stop()
                await core.stop()
                await llm.stop()

    @async_test(60)
    async def test_context_plugin_killed_and_restarted_still_answers_hook(self) -> None:
        assert CORE_BIN is not None
        with tempfile.TemporaryDirectory(prefix="weftline-know-restart-") as tmp:
            base = Path(tmp)
            context_dir = base / "context"
            core_dir = base / "core"
            context_dir.mkdir()
            core_dir.mkdir()
            (context_dir / "SOUL.md").write_text(
                "SOUL_RECOVERED: Present after restart.", encoding="utf-8"
            )
            write_user(context_dir, "alice", "ALICE_RECOVERED: Context survived.")

            llm = FakeLlm(lambda _req: {"type": "text", "text": "ok"})
            await llm.start()
            core = CoreProcess(
                CORE_BIN,
                core_dir,
                llm_base_url=llm.base_url,
                skills_url=f"http://127.0.0.1:{free_port()}/mcp",
                hook_timeout="15s",
            )
            ctx1: ContextProcess | None = None
            ctx2: ContextProcess | None = None
            client: TestClient | None = None
            try:
                await core.start()
                ctx1 = ContextProcess(context_dir, core.ws_url)
                await ctx1.start()
                client = TestClient(core.ws_url)
                await client.start()

                # Warm-up run proves ctx1 is connected and answering hooks.
                warm = await client.run_prompt("warmup", session="r1", user_id="alice")
                self.assertEqual(warm["type"], "run.completed")
                self.assertIn("SOUL_RECOVERED", system_content(llm.requests[0]))

                # Kill ctx1, submit a run while context is dead, then start ctx2.
                await ctx1.kill_now()
                run_task = asyncio.create_task(
                    client.run_prompt("after kill", session="r2", user_id="alice")
                )
                ctx2 = ContextProcess(context_dir, core.ws_url)
                await ctx2.start()

                ev = await asyncio.wait_for(run_task, 25)
                self.assertEqual(ev["type"], "run.completed")
                self.assertEqual(len(llm.requests), 2)
                req2 = llm.requests[1]
                self.assertIn("SOUL_RECOVERED", system_content(req2))
                self.assertIn("ALICE_RECOVERED", all_user_contents(req2)[-1])
            finally:
                if client is not None:
                    await client.stop()
                if ctx2 is not None:
                    await ctx2.stop()
                if ctx1 is not None:
                    await ctx1.stop()
                await core.stop()
                await llm.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
