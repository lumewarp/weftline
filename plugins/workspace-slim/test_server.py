"""Integration tests for the workspace-slim MCP server against real Pyodide.

Run inside the built container (after `./plugins/workspace-slim/build.sh`):

    docker run --rm --name weftline-workspace-slim-test \
      --cap-drop ALL --security-opt no-new-privileges \
      --read-only --tmpfs /tmp:rw,size=64m \
      --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
      weftline-workspace-slim python -m unittest -v /app/test_server.py
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import os
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time
import unittest
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.types import (
    CallToolRequest,
    CallToolRequestParams,
    CallToolResult,
    CancelledNotification,
    CancelledNotificationParams,
    ClientNotification,
)

from sandbox import SandboxConfig, session_hash
from server import create_app
from web import MAX_REPLY_BYTES


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _port_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def _find_runner_pids(marker: str | None = None) -> list[int]:
    """Find PIDs of jailed runner processes via /proc."""
    pids: list[int] = []
    marker_bytes = marker.encode("utf-8") if marker else None
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            cmdline = Path(f"/proc/{entry}/cmdline").read_bytes()
        except OSError:
            continue
        if b"/app/runner.ts" not in cmdline and b"/app/jail.py" not in cmdline:
            continue
        if marker_bytes is not None and marker_bytes not in cmdline:
            continue
        pids.append(int(entry))
    return pids


async def _wait_until(
    predicate: Any, *, timeout: float = 15.0, interval: float = 0.05
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = predicate()
        if asyncio.iscoroutine(res):
            res = await res
        if res:
            return
        await asyncio.sleep(interval)
    raise TimeoutError(f"condition not met within {timeout}s")


@contextlib.asynccontextmanager
async def _running_server(
    config: SandboxConfig,
    *,
    token: str = "",
    files_token: str = "",
    call_id_cache_size: int = 4096,
) -> AsyncIterator[tuple[str, int, Any]]:
    port = _free_port()
    app, mgr = create_app(
        config,
        host="127.0.0.1",
        port=port,
        token=token,
        files_token=files_token,
        call_id_cache_size=call_id_cache_size,
    )
    uv_cfg = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        timeout_graceful_shutdown=1,
    )
    server = uvicorn.Server(uv_cfg)
    server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
    serve_task = asyncio.create_task(server.serve())
    try:
        await _wait_until(lambda: server.started or serve_task.done(), timeout=15.0)
        if serve_task.done():
            serve_task.result()
            raise RuntimeError("uvicorn server exited before starting")
        yield f"http://127.0.0.1:{port}", port, mgr
    finally:
        server.should_exit = True
        with contextlib.suppress(Exception):
            await asyncio.wait_for(serve_task, timeout=10.0)


@contextlib.asynccontextmanager
async def _mcp_client(
    base_url: str, *, token: str = ""
) -> AsyncIterator[ClientSession]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with (
        httpx.AsyncClient(headers=headers, timeout=httpx.Timeout(120.0)) as hc,
        streamable_http_client(f"{base_url}/mcp", http_client=hc) as (r, w, _),
        ClientSession(r, w) as session,
    ):
        await session.initialize()
        yield session


def _text_of(res: CallToolResult) -> str:
    return "\n".join(c.text for c in res.content if getattr(c, "type", None) == "text")


class WorkspaceSlimServerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._tmp_root = Path(tempfile.mkdtemp(prefix="ws-slim-srv-"))
        self.addCleanup(lambda: shutil.rmtree(self._tmp_root, ignore_errors=True))

    def _make_config(self, name: str = "data", **overrides: Any) -> SandboxConfig:
        data_dir = self._tmp_root / name
        data_dir.mkdir(parents=True, exist_ok=True)
        return SandboxConfig(data_dir=str(data_dir), **overrides)

    async def test_01_tools_and_annotations_with_and_without_files_token(self) -> None:
        cfg = self._make_config("tools-nofiles")
        async with _running_server(cfg, token="mcp-tok") as (base_url, _, _):
            async with _mcp_client(base_url, token="mcp-tok") as client:
                listed = await client.list_tools()
                by_name = {t.name: t for t in listed.tools}
                self.assertEqual(set(by_name), {"run", "view"})

                run_t = by_name["run"]
                self.assertIn("Python 3.14", run_t.description or "")
                self.assertIn("runpy.run_path", run_t.description or "")
                self.assertNotIn("export tool", run_t.description or "")
                self.assertFalse(run_t.annotations.readOnlyHint)
                self.assertTrue(run_t.annotations.destructiveHint)
                self.assertFalse(run_t.annotations.idempotentHint)
                self.assertFalse(run_t.annotations.openWorldHint)
                props = run_t.inputSchema["properties"]
                self.assertEqual(props["session_id"]["description"], "Filled in by core.")
                self.assertIn("code", props)
                self.assertIn("timeout_seconds", props)

                view_t = by_name["view"]
                self.assertTrue(view_t.annotations.readOnlyHint)
                self.assertFalse(view_t.annotations.destructiveHint)
                self.assertTrue(view_t.annotations.idempotentHint)
                self.assertFalse(view_t.annotations.openWorldHint)

        cfg2 = self._make_config("tools-files")
        async with _running_server(
            cfg2, token="mcp-tok", files_token="files-tok"
        ) as (base_url, _, _):
            async with _mcp_client(base_url, token="mcp-tok") as client:
                listed = await client.list_tools()
                by_name = {t.name: t for t in listed.tools}
                self.assertEqual(set(by_name), {"run", "view", "import", "export"})
                self.assertIn("export tool", by_name["run"].description or "")

                imp_t = by_name["import"]
                self.assertFalse(imp_t.annotations.readOnlyHint)
                self.assertTrue(imp_t.annotations.destructiveHint)
                self.assertTrue(imp_t.annotations.idempotentHint)
                self.assertFalse(imp_t.annotations.openWorldHint)

                exp_t = by_name["export"]
                self.assertTrue(exp_t.annotations.readOnlyHint)
                self.assertFalse(exp_t.annotations.destructiveHint)
                self.assertFalse(exp_t.annotations.idempotentHint)
                self.assertFalse(exp_t.annotations.openWorldHint)

    async def test_02_auth_tokens_wrong_and_equal(self) -> None:
        cfg = self._make_config("auth")
        with self.assertRaises(ValueError):
            create_app(cfg, token="same-tok", files_token="same-tok")

        async with _running_server(
            cfg, token="mcp-secret", files_token="files-secret"
        ) as (base_url, _, _):
            async with httpx.AsyncClient() as hc:
                # Missing / wrong token on /mcp
                r = await hc.post(f"{base_url}/mcp", json={})
                self.assertEqual(r.status_code, 401)
                r = await hc.post(
                    f"{base_url}/mcp",
                    headers={"Authorization": "Bearer files-secret"},
                    json={},
                )
                self.assertEqual(r.status_code, 401)

                # Missing / wrong token on /files
                r = await hc.post(f"{base_url}/files?name=a.txt", content=b"hi")
                self.assertEqual(r.status_code, 401)
                self.assertEqual(r.json(), {"error": "Unauthorized"})
                r = await hc.post(
                    f"{base_url}/files?name=a.txt",
                    headers={"Authorization": "Bearer mcp-secret"},
                    content=b"hi",
                )
                self.assertEqual(r.status_code, 401)

                # Valid files token works on /files
                r = await hc.post(
                    f"{base_url}/files?name=a.txt",
                    headers={"Authorization": "Bearer files-secret"},
                    content=b"hello",
                )
                self.assertEqual(r.status_code, 201)

            # Valid MCP token works on /mcp
            async with _mcp_client(base_url, token="mcp-secret") as client:
                listed = await client.list_tools()
                self.assertEqual(len(listed.tools), 4)

    async def test_03_run_value_stdout_error_and_invalid_utf8(self) -> None:
        cfg = self._make_config("run-basic")
        sid = f"s-{uuid.uuid4().hex}"
        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                # Expression value + stdout
                res = await client.call_tool(
                    "run",
                    {
                        "session_id": sid,
                        "code": "print('hello world')\nsum(i * i for i in range(1, 101))",
                    },
                )
                self.assertFalse(res.isError)
                text = _text_of(res)
                self.assertTrue(text.startswith("ok\n"))
                self.assertIn("note: new workspace started", text)
                self.assertIn("--- stdout ---\nhello world", text)
                self.assertIn("--- value ---\n338350", text)

                # Raised exception: isError is False, status line + traceback present
                res_err = await client.call_tool(
                    "run",
                    {
                        "session_id": sid,
                        "code": "print('before boom')\nraise ValueError('bad input')",
                    },
                )
                self.assertFalse(res_err.isError)
                err_text = _text_of(res_err)
                self.assertTrue(err_text.startswith("error: ValueError: bad input"))
                self.assertNotIn("new workspace started", err_text)
                self.assertIn("--- stdout ---\nbefore boom", err_text)
                self.assertIn("--- traceback ---", err_text)
                self.assertIn("ValueError: bad input", err_text)

                # Invalid UTF-8 on stdout does not crash
                res_u8 = await client.call_tool(
                    "run",
                    {
                        "session_id": sid,
                        "code": (
                            "import sys\n"
                            "sys.stdout.buffer.write(b'raw:\\xff\\xfe:end\\n')\n"
                            "sys.stdout.buffer.flush()\n"
                            "'survived'"
                        ),
                    },
                )
                self.assertFalse(res_u8.isError)
                u8_text = _text_of(res_u8)
                self.assertIn("raw:\ufffd\ufffd:end", u8_text)
                self.assertIn("--- value ---\n'survived'", u8_text)

    async def test_04_reply_over_48kb_shortens_stdout_not_value_or_traceback(self) -> None:
        cfg = self._make_config("reply-cap")
        sid = f"s-{uuid.uuid4().hex}"
        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                # 1. Value must survive intact while stdout is shortened
                code_val = (
                    "import sys\n"
                    "sys.stdout.write('A' * 32000)\n"
                    "sys.stderr.write('B' * 8000)\n"
                    "'V' * 14000 + '_VALUE_TAIL_OK'"
                )
                res_val = await client.call_tool(
                    "run", {"session_id": sid, "code": code_val}
                )
                self.assertFalse(res_val.isError)
                t_val = _text_of(res_val)
                self.assertLessEqual(len(t_val.encode("utf-8")), MAX_REPLY_BYTES)
                self.assertIn("[stdout truncated to fit 48 KB reply limit]", t_val)
                self.assertIn("--- value ---", t_val)
                self.assertIn("_VALUE_TAIL_OK'", t_val)

                # 2. Traceback must survive intact while stdout is shortened
                code_tb = (
                    "import sys\n"
                    "sys.stdout.write('C' * 32000)\n"
                    "sys.stderr.write('D' * 8000)\n"
                    "raise RuntimeError('E' * 13000 + '_TB_TAIL_OK')"
                )
                res_tb = await client.call_tool(
                    "run", {"session_id": sid, "code": code_tb}
                )
                self.assertFalse(res_tb.isError)
                t_tb = _text_of(res_tb)
                self.assertLessEqual(len(t_tb.encode("utf-8")), MAX_REPLY_BYTES)
                self.assertIn("[stdout truncated to fit 48 KB reply limit]", t_tb)
                self.assertIn("--- traceback ---", t_tb)
                self.assertIn("_TB_TAIL_OK", t_tb)

    async def test_05_files_persist_across_calls_restarts_and_sessions_are_isolated(
        self,
    ) -> None:
        cfg = self._make_config("persist")
        sid_a = f"a-{uuid.uuid4().hex}"
        sid_b = f"b-{uuid.uuid4().hex}"

        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                r1 = await client.call_tool(
                    "run",
                    {
                        "session_id": sid_a,
                        "code": "open('/work/note.txt', 'w').write('alpha-secret')",
                    },
                )
                self.assertFalse(r1.isError)

                # Same session sees file on next call
                r2 = await client.call_tool(
                    "run",
                    {"session_id": sid_a, "code": "open('/work/note.txt').read()"},
                )
                self.assertFalse(r2.isError)
                self.assertIn("'alpha-secret'", _text_of(r2))

                # Different session does not see it
                r3 = await client.call_tool(
                    "run",
                    {
                        "session_id": sid_b,
                        "code": "import os; os.path.exists('/work/note.txt')",
                    },
                )
                self.assertFalse(r3.isError)
                self.assertIn("--- value ---\nFalse", _text_of(r3))

        # New server instance on the same data folder still has session A's file
        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                r4 = await client.call_tool(
                    "run",
                    {"session_id": sid_a, "code": "open('/work/note.txt').read()"},
                )
                self.assertFalse(r4.isError)
                self.assertIn("'alpha-secret'", _text_of(r4))
                self.assertNotIn("new workspace started", _text_of(r4))

    async def test_06_file_roundtrip_upload_import_savefig_view_export_download(
        self,
    ) -> None:
        cfg = self._make_config("files-roundtrip")
        sid = f"files-{uuid.uuid4().hex}"
        csv_bytes = b"x,y\n1,2\n2,5\n3,11\n4,19\n"

        async with _running_server(
            cfg, token="mcp-t", files_token="files-t"
        ) as (base_url, _, _):
            async with httpx.AsyncClient(
                headers={"Authorization": "Bearer files-t"}
            ) as hc:
                up = await hc.post(
                    f"{base_url}/files?name=data.csv", content=csv_bytes
                )
                self.assertEqual(up.status_code, 201)
                file_id = up.json()["id"]

            async with _mcp_client(base_url, token="mcp-t") as client:
                imp = await client.call_tool(
                    "import",
                    {"session_id": sid, "file_id": file_id, "path": "data.csv"},
                )
                self.assertFalse(imp.isError)
                self.assertIn("Imported /work/data.csv", _text_of(imp))

                plot_code = (
                    "import hashlib, pandas as pd, matplotlib.pyplot as plt\n"
                    "df = pd.read_csv('/work/data.csv')\n"
                    "fig, ax = plt.subplots(figsize=(4, 3))\n"
                    "ax.plot(df['x'], df['y'])\n"
                    "fig.savefig('/work/plot.png', dpi=100)\n"
                    "hashlib.sha256(open('/work/plot.png', 'rb').read()).hexdigest()\n"
                )
                run_res = await client.call_tool(
                    "run", {"session_id": sid, "code": plot_code}
                )
                self.assertFalse(run_res.isError, _text_of(run_res))
                run_text = _text_of(run_res)
                expected_sha = run_text.split("--- value ---\n", 1)[1].strip().strip("'")
                self.assertEqual(len(expected_sha), 64)

                # View the generated image
                view_res = await client.call_tool(
                    "view", {"session_id": sid, "path": "plot.png"}
                )
                self.assertFalse(view_res.isError, _text_of(view_res))
                img_blocks = [
                    c for c in view_res.content if getattr(c, "type", None) == "image"
                ]
                self.assertEqual(len(img_blocks), 1)
                self.assertEqual(img_blocks[0].mimeType, "image/png")
                decoded = base64.b64decode(img_blocks[0].data)
                self.assertTrue(decoded.startswith(b"\x89PNG\r\n\x1a\n"))

                # Export plot.png
                exp_res = await client.call_tool(
                    "export", {"session_id": sid, "path": "plot.png"}
                )
                self.assertFalse(exp_res.isError, _text_of(exp_res))
                exp_id = ""
                for line in _text_of(exp_res).splitlines():
                    if line.startswith("file_id: "):
                        exp_id = line.split(": ", 1)[1].strip()
                self.assertTrue(exp_id.startswith("file_"))

            # Download via HTTP and byte-compare via SHA-256
            async with httpx.AsyncClient(
                headers={"Authorization": "Bearer files-t"}
            ) as hc:
                dl = await hc.get(f"{base_url}/files/{exp_id}")
                self.assertEqual(dl.status_code, 200)
                self.assertEqual(
                    hashlib.sha256(dl.content).hexdigest(), expected_sha
                )

    async def test_07_client_cancel_ends_process_within_2_seconds(self) -> None:
        cfg = self._make_config("cancel")
        sid = f"cancel-{uuid.uuid4().hex}"
        sid_hash = session_hash(sid)
        work_dir = Path(cfg.data_dir) / "sessions" / sid_hash / "work"

        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                req_id = client._request_id
                req = CallToolRequest(
                    method="tools/call",
                    params=CallToolRequestParams(
                        name="run",
                        arguments={
                            "session_id": sid,
                            "code": (
                                "import time\n"
                                "open('/work/started', 'w').write('go')\n"
                                "time.sleep(60)\n"
                            ),
                        },
                    ),
                )
                call_task = asyncio.create_task(
                    client.send_request(req, CallToolResult)
                )
                try:
                    await _wait_until(
                        lambda: (work_dir / "started").exists()
                        and bool(_find_runner_pids(sid_hash)),
                        timeout=20.0,
                    )
                    t0 = time.monotonic()
                    await client.send_notification(
                        ClientNotification(
                            CancelledNotification(
                                method="notifications/cancelled",
                                params=CancelledNotificationParams(
                                    requestId=req_id,
                                    reason="client cancelled",
                                ),
                            )
                        )
                    )
                    await _wait_until(
                        lambda: not _find_runner_pids(sid_hash), timeout=2.0
                    )
                    elapsed = time.monotonic() - t0
                    self.assertLess(elapsed, 2.0)
                finally:
                    call_task.cancel()
                    with contextlib.suppress(BaseException):
                        await call_task

    async def test_08_repeated_call_id_is_refused(self) -> None:
        cfg = self._make_config("callid")
        sid = f"callid-{uuid.uuid4().hex}"
        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                req = CallToolRequest(
                    method="tools/call",
                    params=CallToolRequestParams(
                        name="run",
                        arguments={
                            "session_id": sid,
                            "code": (
                                "p = '/work/hits'\n"
                                "n = int(open(p).read()) if __import__('os').path.exists(p) else 0\n"
                                "open(p, 'w').write(str(n + 1))\n"
                                "n + 1"
                            ),
                        },
                        _meta={"weftline/call_id": "dup-call-1"},
                    ),
                )
                first = await client.send_request(req, CallToolResult)
                self.assertFalse(first.isError)
                self.assertIn("--- value ---\n1", _text_of(first))

                second = await client.send_request(req, CallToolResult)
                self.assertTrue(second.isError)
                self.assertIn("Repeated call_id", _text_of(second))

                check = await client.call_tool(
                    "run", {"session_id": sid, "code": "open('/work/hits').read()"}
                )
                self.assertFalse(check.isError)
                self.assertIn("'1'", _text_of(check))

    async def test_09_timeout_and_preemption(self) -> None:
        cfg = self._make_config("timeout-preempt")
        sid_to = f"to-{uuid.uuid4().hex}"
        sid_pr = f"pr-{uuid.uuid4().hex}"
        pr_hash = session_hash(sid_pr)
        pr_work = Path(cfg.data_dir) / "sessions" / pr_hash / "work"

        async with _running_server(cfg) as (base_url, _, _):
            async with _mcp_client(base_url) as client:
                # Timeout returns isError=True with captured output
                res_to = await client.call_tool(
                    "run",
                    {
                        "session_id": sid_to,
                        "code": (
                            "import time\n"
                            "print('before-timeout', flush=True)\n"
                            "while True:\n"
                            "    time.sleep(0.2)\n"
                        ),
                        "timeout_seconds": 3,
                    },
                )
                self.assertTrue(res_to.isError)
                t_to = _text_of(res_to)
                self.assertIn("timed out", t_to.lower())
                self.assertIn("before-timeout", t_to)

            # Newer call preempts older call on the same session
            async with (
                _mcp_client(base_url) as c1,
                _mcp_client(base_url) as c2,
            ):
                older = asyncio.create_task(
                    c1.call_tool(
                        "run",
                        {
                            "session_id": sid_pr,
                            "code": (
                                "import time\n"
                                "open('/work/old_started', 'w').write('1')\n"
                                "time.sleep(60)\n"
                            ),
                        },
                    )
                )
                await _wait_until(
                    lambda: (pr_work / "old_started").exists(), timeout=20.0
                )
                newer = await c2.call_tool(
                    "run", {"session_id": sid_pr, "code": "'newer-won'"}
                )
                older_res = await asyncio.wait_for(older, timeout=15.0)
                self.assertFalse(newer.isError)
                self.assertIn("'newer-won'", _text_of(newer))
                self.assertTrue(older_res.isError)
                self.assertIn("newer call", _text_of(older_res).lower())

    async def test_10_four_sessions_in_parallel(self) -> None:
        cfg = self._make_config("parallel4")
        sids = [f"par-{i}-{uuid.uuid4().hex}" for i in range(4)]

        async with _running_server(cfg) as (base_url, _, _):
            async def _run_one(idx: int) -> str:
                async with _mcp_client(base_url) as client:
                    res = await client.call_tool(
                        "run",
                        {
                            "session_id": sids[idx],
                            "code": (
                                f"open('/work/id.txt', 'w').write('{idx}')\n"
                                f"sum(range({1000 + idx}))"
                            ),
                        },
                    )
                    self.assertFalse(res.isError, _text_of(res))
                    return _text_of(res)

            results = await asyncio.gather(*(_run_one(i) for i in range(4)))
            for i, text in enumerate(results):
                expected = sum(range(1000 + i))
                self.assertIn(f"--- value ---\n{expected}", text)

    async def test_11_sigterm_during_run_and_second_server_refused(self) -> None:
        data_dir = self._tmp_root / "subproc-data"
        data_dir.mkdir(parents=True, exist_ok=True)
        port1 = _free_port()
        port2 = _free_port()
        sid = f"sigterm-{uuid.uuid4().hex}"
        sid_hash = session_hash(sid)
        work_dir = data_dir / "sessions" / sid_hash / "work"

        env1 = dict(os.environ)
        env1.update(
            {
                "WORKSPACE_DATA_DIR": str(data_dir),
                "WORKSPACE_HOST": "127.0.0.1",
                "WORKSPACE_PORT": str(port1),
                "WORKSPACE_TOKEN": "sub-tok",
            }
        )
        proc1 = await asyncio.create_subprocess_exec(
            sys.executable,
            "/app/server.py",
            env=env1,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            await _wait_until(lambda: _port_open(port1), timeout=15.0)

            # Second server on the same data folder must fail cleanly
            env2 = dict(env1)
            env2["WORKSPACE_PORT"] = str(port2)
            proc2 = await asyncio.create_subprocess_exec(
                sys.executable,
                "/app/server.py",
                env=env2,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                _, stderr2 = await asyncio.wait_for(proc2.communicate(), timeout=15.0)
            except BaseException:
                proc2.kill()
                await proc2.wait()
                raise
            self.assertNotEqual(proc2.returncode, 0)
            self.assertIn(
                b"already using this data directory",
                stderr2,
                stderr2.decode("utf-8", errors="replace"),
            )

            # Now start a long run on server 1, then send SIGTERM
            base_url = f"http://127.0.0.1:{port1}"

            def _fire_long_run(done_ev: threading.Event) -> None:
                async def _inner() -> None:
                    with contextlib.suppress(BaseException):
                        async with _mcp_client(base_url, token="sub-tok") as client:
                            await client.call_tool(
                                "run",
                                {
                                    "session_id": sid,
                                    "code": (
                                        "import time\n"
                                        "open('/work/running', 'w').write('1')\n"
                                        "time.sleep(60)\n"
                                    ),
                                },
                            )
                    done_ev.set()

                asyncio.run(_inner())

            done_ev = threading.Event()
            t = threading.Thread(target=_fire_long_run, args=(done_ev,), daemon=True)
            t.start()

            await _wait_until(
                lambda: (work_dir / "running").exists()
                and bool(_find_runner_pids(sid_hash)),
                timeout=20.0,
            )
            t0 = time.monotonic()
            proc1.send_signal(signal.SIGTERM)
            await asyncio.wait_for(proc1.wait(), timeout=5.0)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 5.0)
            await _wait_until(lambda: not _find_runner_pids(sid_hash), timeout=2.0)
            t.join(timeout=5.0)
        finally:
            if proc1.returncode is None:
                proc1.kill()
                await proc1.wait()

    async def test_12_broken_jail_refuses_to_start_before_opening_port(self) -> None:
        fake_dir = self._tmp_root / "fake_launch"
        fake_dir.mkdir(parents=True, exist_ok=True)
        (fake_dir / "launch.py").write_text(
            "def check_jail() -> None:\n"
            "    raise RuntimeError('Landlock is unavailable in test probe')\n",
            encoding="utf-8",
        )
        data_dir = self._tmp_root / "broken-jail-data"
        data_dir.mkdir(parents=True, exist_ok=True)
        port = _free_port()

        env = dict(os.environ)
        env.update(
            {
                "PYTHONPATH": "/app",
                "WORKSPACE_DATA_DIR": str(data_dir),
                "WORKSPACE_HOST": "127.0.0.1",
                "WORKSPACE_PORT": str(port),
            }
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import server; server.main()",
            cwd=str(fake_dir),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            _, stderr = await asyncio.wait_for(proc.communicate(), timeout=15.0)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        err_lines = [
            line
            for line in stderr.decode("utf-8", errors="replace").splitlines()
            if line.strip()
        ]
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(err_lines), 1, f"expected 1 stderr line, got {err_lines!r}")
        self.assertTrue(
            err_lines[0].startswith("workspace-slim startup error: "), err_lines[0]
        )
        self.assertIn("Landlock is unavailable in test probe", err_lines[0])
        self.assertFalse(_port_open(port))


if __name__ == "__main__":
    unittest.main()
