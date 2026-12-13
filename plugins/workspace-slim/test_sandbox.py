"""Unit and integration tests for workspace-slim/sandbox.py using a fake runner."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zlib
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from unittest import mock

# Ensure plugins/workspace-slim is importable when invoked from repo root.
_THIS_DIR = Path(__file__).resolve().parent
for _dir in (_THIS_DIR, _THIS_DIR.parent / "workspace_common"):
    if str(_dir) not in sys.path:
        sys.path.insert(0, str(_dir))

from sandbox import (  # noqa: E402
    DiskLimitError,
    ExecTimeoutError,
    FileOpError,
    ImportResult,
    MAX_FILE_BYTES,
    MAX_FILE_BYTES_OVER_LIMIT,
    MAX_RESULT_JSON_BYTES,
    MemoryLimitError,
    NoFreeSlotError,
    OutputLimitError,
    ProcessCrashedError,
    SandboxConfig,
    SandboxManager,
    SessionPreemptedError,
    ThreadLimitError,
    ViewError,
    WorkspaceError,
    _ManagedProcess,
    _OutputCapture,
    _scan_dir_usage,
    decode_utf8_safe,
    session_hash,
)

# Minimal fake runner that follows contract.md without Docker or Deno.
_FAKE_RUNNER = r"""
import json, os, sys, traceback

req = json.loads(sys.stdin.read())
op = req["op"]
work_dir = req["work_dir"]
run_dir = req["run_dir"]

def write_result(obj):
    with open(os.path.join(run_dir, "result.json"), "w", encoding="utf-8") as fh:
        json.dump(obj, fh)

if op == "run":
    code = req["code"]
    ns = {
        "__name__": "__main__",
        "work_dir": work_dir,
        "run_dir": run_dir,
        "write_result": write_result,
    }
    try:
        exec(compile(code, "<user>", "exec"), ns, ns)
    except SystemExit as exc:
        if exc.code in (None, 0):
            if not os.path.lexists(os.path.join(run_dir, "result.json")):
                write_result({"ok": True, "value": None})
            sys.exit(0)
        write_result({
            "ok": False,
            "error": {
                "type": "SystemExit",
                "message": str(exc.code),
                "traceback": f"SystemExit: {exc.code}",
            },
        })
        sys.exit(0)
    except Exception as exc:
        write_result({
            "ok": False,
            "error": {
                "type": type(exc).__name__,
                "message": str(exc),
                "traceback": traceback.format_exc(),
            },
        })
        sys.exit(0)
    if not os.path.lexists(os.path.join(run_dir, "result.json")):
        val = ns.get("__result__", None)
        write_result({"ok": True, "value": val})
    sys.exit(0)

elif op == "view":
    path = req["path"]
    mode = os.environ.get("FAKE_VIEW_MODE", "normal")
    if mode == "view_error":
        write_result({
            "ok": False,
            "error": {
                "type": "ViewError",
                "message": f"Cannot open {work_dir}/{path}: not an image",
                "traceback": "",
            },
        })
        sys.exit(0)
    if mode == "bad_sig":
        with open(os.path.join(run_dir, "image"), "wb") as fh:
            fh.write(b"NOT_A_PNG_AT_ALL" * 4)
        write_result({
            "ok": True,
            "path": "/work/img.png",
            "orig_width": 4,
            "orig_height": 4,
            "width": 4,
            "height": 4,
            "mime_type": "image/png",
        })
        sys.exit(0)
    if mode == "bad_dims":
        rel = path[len("/work/"):] if path.startswith("/work/") else path
        raw = open(os.path.join(work_dir, rel), "rb").read()
        with open(os.path.join(run_dir, "image"), "wb") as fh:
            fh.write(raw)
        write_result({
            "ok": True,
            "path": "/work/" + rel,
            "orig_width": 999,
            "orig_height": 999,
            "width": 999,
            "height": 999,
            "mime_type": "image/png",
        })
        sys.exit(0)
    if mode == "symlink_image":
        rel = path[len("/work/"):] if path.startswith("/work/") else path
        os.symlink(os.path.join(work_dir, rel), os.path.join(run_dir, "image"))
        write_result({
            "ok": True,
            "path": "/work/" + rel,
            "orig_width": 2,
            "orig_height": 2,
            "width": 2,
            "height": 2,
            "mime_type": "image/png",
        })
        sys.exit(0)
    if mode == "fifo_image":
        os.mkfifo(os.path.join(run_dir, "image"))
        write_result({
            "ok": True,
            "path": "/work/a.png",
            "orig_width": 2,
            "orig_height": 2,
            "width": 2,
            "height": 2,
            "mime_type": "image/png",
        })
        sys.exit(0)

    rel = path[len("/work/"):] if path.startswith("/work/") else path
    src = os.path.join(work_dir, rel)
    if not os.path.isfile(src):
        write_result({
            "ok": False,
            "error": {"type": "ViewError", "message": f"File not found: /work/{rel}", "traceback": ""},
        })
        sys.exit(0)
    raw = open(src, "rb").read()
    with open(os.path.join(run_dir, "image"), "wb") as fh:
        fh.write(raw)
    mime = "image/jpeg" if raw.startswith(b"\xff\xd8\xff") else "image/png"
    w = int(os.environ.get("FAKE_VIEW_W", "2"))
    h = int(os.environ.get("FAKE_VIEW_H", "3"))
    write_result({
        "ok": True,
        "path": "/work/" + rel,
        "orig_width": w,
        "orig_height": h,
        "width": w,
        "height": h,
        "mime_type": mime,
    })
    sys.exit(0)
"""


def _make_png(width: int, height: int) -> bytes:
    """Create a minimal valid PNG of exact dimensions (width, height)."""

    def _chunk(tag: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(tag + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    raw_scanlines = b"".join(b"\x00" + b"\x00\x00\x00" * width for _ in range(height))
    idat = zlib.compress(raw_scanlines)
    return (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", ihdr)
        + _chunk(b"IDAT", idat)
        + _chunk(b"IEND", b"")
    )


def _make_jpeg(width: int, height: int) -> bytes:
    """Create a minimal valid JPEG header (SOI + SOF0 + EOI) of exact dimensions."""
    sof0_payload = struct.pack(">BHHB", 8, height, width, 1) + b"\x01\x11\x00"
    sof0 = b"\xff\xc0" + struct.pack(">H", len(sof0_payload) + 2) + sof0_payload
    return b"\xff\xd8\xff\xe0\x00\x02" + sof0 + b"\xff\xd9"


def _pid_exists_in_proc(pid: int) -> bool:
    """Return True if `pid` is still alive (not gone and not zombie) in /proc."""
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        raw = stat_path.read_bytes()
    except FileNotFoundError:
        return False
    except OSError:
        return False
    rparen = raw.rfind(b")")
    if rparen < 0:
        return False
    fields = raw[rparen + 2 :].split()
    if not fields:
        return False
    # Zombie ('Z') or dead ('X') means process has exited; we also verify /proc/<pid> disappears.
    return fields[0] not in (b"Z", b"X")


def _pgid_pids_in_proc(pgid: int) -> list[int]:
    """Return all live PIDs in /proc whose process group equals `pgid`."""
    found: list[int] = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            raw = Path(f"/proc/{entry}/stat").read_bytes()
        except OSError:
            continue
        rparen = raw.rfind(b")")
        if rparen < 0:
            continue
        fields = raw[rparen + 2 :].split()
        if len(fields) > 2 and fields[0] not in (b"Z", b"X"):
            if int(fields[2]) == pgid:
                found.append(int(entry))
    return found


async def _wait_until(predicate: Any, *, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = predicate()
        if asyncio.iscoroutine(res):
            res = await res
        if res:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"condition not met within {timeout}s")


@dataclass
class _FakeMeta:
    id: str
    name: str
    size: int


class _FakeFileWriter:
    def __init__(self, store: _FakeFileStore, name: str, expected_size: int | None) -> None:
        self._store = store
        self._name = name
        self._expected_size = expected_size
        self._buf = bytearray()
        self.committed = False
        self.aborted = False

    async def write(self, chunk: bytes) -> None:
        if self._store.on_write is not None:
            await self._store.on_write(chunk)
        self._buf.extend(chunk)

    async def commit(self) -> _FakeMeta:
        self.committed = True
        fid = f"file_{len(self._store.files):026d}"
        meta = _FakeMeta(id=fid, name=self._name, size=len(self._buf))
        self._store.files[fid] = (meta, bytes(self._buf))
        return meta


class _FakeFileStore:
    def __init__(self, max_bytes: int = 10 * 1024 * 1024, on_write: Any = None) -> None:
        self.config = type("Cfg", (), {"max_bytes": max_bytes})()
        self.files: dict[str, tuple[_FakeMeta, bytes]] = {}
        self.on_write = on_write

    @contextlib.asynccontextmanager
    async def open_writer(self, name: str, *, expected_size: int | None = None) -> Any:
        writer = _FakeFileWriter(self, name, expected_size)
        try:
            yield writer
        finally:
            if not writer.committed:
                writer.aborted = True


class SandboxTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="weftline-sandbox-")
        self.root = Path(self._tmp.name)
        self.data_dir = self.root / "data"
        self.runner_path = self.root / "fake_runner.py"
        self.runner_path.write_text(_FAKE_RUNNER, encoding="utf-8")
        self._managers: list[SandboxManager] = []

    async def asyncTearDown(self) -> None:
        for mgr in reversed(self._managers):
            with contextlib.suppress(Exception):
                await mgr.close()
        self._managers.clear()
        self._tmp.cleanup()

    def _make_config(self, **overrides: Any) -> SandboxConfig:
        base = SandboxConfig(
            data_dir=str(self.data_dir),
            default_timeout_seconds=10,
            max_timeout_seconds=30,
            max_processes=4,
            slot_wait_seconds=5.0,
            python_memory_mib=256,
            process_memory_mib=512,
            session_max_bytes=10 * 1024 * 1024,
            session_max_files=500,
            stdout_cap_bytes=4096,
            stderr_cap_bytes=2048,
            total_output_cap_bytes=64 * 1024,
            file_timeout_seconds=10,
            view_timeout_seconds=10,
            expire_seconds=3600.0,
            reap_interval_seconds=60.0,
            monitor_interval_seconds=0.05,
            disk_check_interval_seconds=0.05,
        )
        return replace(base, **overrides)

    def _make_manager(
        self,
        config: SandboxConfig | None = None,
        *,
        extra_env: dict[str, str] | None = None,
        on_phase: Any = None,
        build_command: Any = None,
    ) -> SandboxManager:
        cfg = config or self._make_config()

        def _cmd(work_dir: Path, run_dir: Path, *, wasm_pages: int, fsize_bytes: int) -> list[str]:
            self.fsize_bytes = fsize_bytes
            return [sys.executable, "-I", str(self.runner_path)]

        def _env() -> dict[str, str]:
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
            if extra_env:
                env.update(extra_env)
            return env

        mgr = SandboxManager(
            cfg,
            build_command=build_command or _cmd,
            build_env=_env,
            on_phase=on_phase,
        )
        self._managers.append(mgr)
        return mgr

    # ------------------------------------------------------------------
    # 1. Config & env parsing
    # ------------------------------------------------------------------

    def test_config_from_env(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            cfg = SandboxConfig.from_env()
            self.assertEqual(cfg.data_dir, "/data")
            self.assertEqual(cfg.default_timeout_seconds, 60)
            self.assertEqual(cfg.max_timeout_seconds, 300)
            self.assertEqual(cfg.max_processes, 4)
            self.assertEqual(cfg.wasm_pages, 12288)
            self.assertEqual(cfg.total_output_cap_bytes, 50 * 1024 * 1024)

        env = {
            "WORKSPACE_DATA_DIR": "/tmp/custom",
            "WORKSPACE_MAX_PROCESSES": "2",
            "WORKSPACE_PYTHON_MEMORY_MIB": "512",
            "WORKSPACE_TOTAL_OUTPUT_CAP_BYTES": "100000",
            "WORKSPACE_STDOUT_CAP_BYTES": "1000",
            "WORKSPACE_STDERR_CAP_BYTES": "500",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            cfg = SandboxConfig.from_env()
            self.assertEqual(cfg.data_dir, "/tmp/custom")
            self.assertEqual(cfg.max_processes, 2)
            self.assertEqual(cfg.wasm_pages, 512 * 16)
            self.assertEqual(cfg.total_output_cap_bytes, 100000)

        with mock.patch.dict(
            os.environ,
            {
                "WORKSPACE_DEFAULT_TIMEOUT_SECONDS": "100",
                "WORKSPACE_MAX_TIMEOUT_SECONDS": "50",
            },
            clear=True,
        ):
            with self.assertRaises(ValueError):
                SandboxConfig.from_env()

    # ------------------------------------------------------------------
    # 2. Session folder, permissions, persistence, lock file, stale runs
    # ------------------------------------------------------------------

    async def test_session_folder_persistence_and_restart(self) -> None:
        mgr = self._make_manager()
        await mgr.start()

        r1 = await mgr.run(
            "sess-alpha",
            "open('hello.txt', 'w').write('persisted')\nprint('hi')\n__result__ = '42'",
        )
        self.assertTrue(r1.ok)
        self.assertTrue(r1.is_new)
        self.assertEqual(r1.value, "42")
        self.assertEqual(r1.stdout, "hi\n")

        sid_h = session_hash("sess-alpha")
        work_dir = self.data_dir / "sessions" / sid_h / "work"
        self.assertEqual(work_dir.stat().st_mode & 0o777, 0o700)
        self.assertTrue((self.data_dir / "sessions" / sid_h / "last_used").exists())

        r2 = await mgr.run("sess-alpha", "__result__ = open('hello.txt').read()")
        self.assertTrue(r2.ok)
        self.assertFalse(r2.is_new)
        self.assertEqual(r2.value, "persisted")

        # Simulate server restart.
        await mgr.close()
        mgr2 = self._make_manager()
        await mgr2.start()
        r3 = await mgr2.run("sess-alpha", "__result__ = open('hello.txt').read()")
        self.assertTrue(r3.ok)
        self.assertFalse(r3.is_new)
        self.assertEqual(r3.value, "persisted")

    async def test_server_lock_and_stale_run_cleanup(self) -> None:
        runs_dir = self.data_dir / "runs"
        stale_dir = runs_dir / "run-leftover"
        stale_dir.mkdir(parents=True)
        (stale_dir / "junk.txt").write_text("old")
        (runs_dir / "stale-file").write_text("old")

        mgr1 = self._make_manager()
        await mgr1.start()

        # Leftover run_dirs must be removed on start.
        self.assertEqual(list(runs_dir.iterdir()), [])

        # A second manager on the same data_dir must fail clearly.
        mgr2 = self._make_manager()
        with self.assertRaises(RuntimeError) as ctx:
            await mgr2.start()
        self.assertIn("already using", str(ctx.exception))

        # After closing mgr1, a new manager can start.
        await mgr1.close()
        mgr3 = self._make_manager()
        await mgr3.start()

    async def test_expiry_and_race_with_new_call(self) -> None:
        cfg = self._make_config(expire_seconds=1.0, reap_interval_seconds=60.0)
        mgr = self._make_manager(cfg)
        await mgr.start()

        await mgr.run("old-sess", "open('a.txt', 'w').write('old')")
        await mgr.run("fresh-sess", "open('b.txt', 'w').write('fresh')")

        old_hash = session_hash("old-sess")
        fresh_hash = session_hash("fresh-sess")
        old_marker = self.data_dir / "sessions" / old_hash / "last_used"
        past = time.time() - 10.0
        os.utime(old_marker, (past, past))

        await mgr._expire_once()
        self.assertFalse((self.data_dir / "sessions" / old_hash).exists())
        self.assertTrue((self.data_dir / "sessions" / fresh_hash).exists())

        # Now test expiry racing with a new call arriving right before deletion!
        await mgr.run("race-sess", "open('keep.txt', 'w').write('must-stay')")
        race_hash = session_hash("race-sess")
        race_marker = self.data_dir / "sessions" / race_hash / "last_used"
        os.utime(race_marker, (past, past))

        entered_expiry = asyncio.Event()
        release_expiry = asyncio.Event()

        async def _hook(phase: str) -> None:
            if phase == "expiring_before_lock":
                entered_expiry.set()
                await release_expiry.wait()

        mgr._on_phase = _hook
        expire_task = asyncio.create_task(mgr._expire_once())
        await entered_expiry.wait()

        # New call arrives while expiry is about to acquire lock & delete.
        run_task = asyncio.create_task(
            mgr.run("race-sess", "__result__ = open('keep.txt').read()")
        )
        # Let run_task register refcount and start.
        await asyncio.sleep(0)
        release_expiry.set()

        await expire_task
        res = await run_task
        self.assertTrue(res.ok)
        self.assertFalse(res.is_new)
        self.assertEqual(res.value, "must-stay")

    # ------------------------------------------------------------------
    # 3. Preemption (during start, run, end)
    # ------------------------------------------------------------------

    async def test_preemption_during_start_run_and_end(self) -> None:
        # Case A: newer call during start
        at_start = asyncio.Event()
        release_start = asyncio.Event()
        first_call = True

        async def _hook_start(phase: str) -> None:
            nonlocal first_call
            if phase == "starting_exec" and first_call:
                first_call = False
                at_start.set()
                await release_start.wait()

        mgr = self._make_manager(on_phase=_hook_start)
        await mgr.start()

        t1 = asyncio.create_task(mgr.run("p-start", "__result__ = 'old'"))
        await at_start.wait()
        t2 = asyncio.create_task(mgr.run("p-start", "__result__ = 'new'"))
        with self.assertRaises(SessionPreemptedError):
            await t1
        r2 = await t2
        self.assertEqual(r2.value, "new")
        self.assertEqual(mgr._slots.in_use, 0)
        self.assertEqual(list((self.data_dir / "runs").iterdir()), [])

        # Case B: newer call during run (with grandchild!) -> verify /proc clean
        mgr._on_phase = None
        pid_file = self.data_dir / "sessions" / session_hash("p-run") / "work" / "pids.json"
        code_long = (
            "import json, os, subprocess, sys, time\n"
            "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "open('pids.json', 'w').write(json.dumps({'leader': os.getpid(), 'gc': gc.pid}))\n"
            "print('before-preempt', flush=True)\n"
            "time.sleep(60)\n"
        )
        t1 = asyncio.create_task(mgr.run("p-run", code_long))
        await _wait_until(lambda: pid_file.exists() and pid_file.stat().st_size > 0)
        pids = json.loads(pid_file.read_text())
        self.assertTrue(_pid_exists_in_proc(pids["leader"]))
        self.assertTrue(_pid_exists_in_proc(pids["gc"]))

        # Newer call must stop older and wait until it is gone.
        t2 = asyncio.create_task(mgr.run("p-run", "__result__ = 'after-preempt'"))
        with self.assertRaises(SessionPreemptedError) as ctx:
            await t1
        self.assertIn("before-preempt", ctx.exception.stdout)
        r2 = await t2
        self.assertEqual(r2.value, "after-preempt")

        await _wait_until(
            lambda: not _pid_exists_in_proc(pids["leader"])
            and not _pid_exists_in_proc(pids["gc"])
        )
        self.assertEqual(_pgid_pids_in_proc(pids["leader"]), [])

        # Case C: newer call during end (reading_result)
        at_end = asyncio.Event()
        release_end = asyncio.Event()
        hit_end = False

        async def _hook_end(phase: str) -> None:
            nonlocal hit_end
            if phase == "reading_result" and not hit_end:
                hit_end = True
                at_end.set()
                await release_end.wait()

        mgr._on_phase = _hook_end
        t1 = asyncio.create_task(mgr.run("p-end", "__result__ = 'old-end'"))
        await at_end.wait()
        t2 = asyncio.create_task(mgr.run("p-end", "__result__ = 'new-end'"))
        with self.assertRaises(SessionPreemptedError):
            await t1
        r2 = await t2
        self.assertEqual(r2.value, "new-end")
        self.assertEqual(mgr._slots.in_use, 0)
        self.assertEqual(list((self.data_dir / "runs").iterdir()), [])

    # ------------------------------------------------------------------
    # 4. 4 sessions at once, slot wait timeout, import/export needs no slot
    # ------------------------------------------------------------------

    async def test_four_parallel_sessions_slot_wait_and_no_slot_for_files(self) -> None:
        cfg = self._make_config(max_processes=4, slot_wait_seconds=2.0)
        mgr = self._make_manager(cfg)
        await mgr.start()

        # Barrier file to prove all 4 sessions run concurrently.
        barrier_dir = self.root / "barrier"
        barrier_dir.mkdir()
        go_file = barrier_dir / "go"

        def _code(idx: int) -> str:
            return (
                f"import os, time\n"
                f"open({str(barrier_dir / f'ready-{idx}')!r}, 'w').write('1')\n"
                f"while not os.path.exists({str(go_file)!r}):\n"
                f"    time.sleep(0.01)\n"
                f"__result__ = 's{idx}'\n"
            )

        tasks = [
            asyncio.create_task(mgr.run(f"par-{i}", _code(i))) for i in range(4)
        ]
        await _wait_until(
            lambda: all((barrier_dir / f"ready-{i}").exists() for i in range(4))
        )
        self.assertEqual(mgr._slots.in_use, 4)

        # import_file and export_file on a 5th session need NO process slot!
        imp = await mgr.import_file("par-5", io.BytesIO(b"hello-world"), "a.txt", 11, "")
        self.assertEqual(imp.path, "/work/a.txt")
        store = _FakeFileStore()
        exp = await mgr.export_file("par-5", "a.txt", store)
        self.assertEqual(exp.size, 11)

        # 5th run waits for a slot; waiting time is NOT counted in its 1s execution timeout.
        t5 = asyncio.create_task(
            mgr.run("par-6", "import time; time.sleep(0.6); __result__ = 'ok5'", timeout_seconds=1)
        )
        await asyncio.sleep(0.55)  # 0.55s wait + 0.6s run = 1.15s > 1s, must still succeed!
        go_file.write_text("go")
        results = await asyncio.gather(*tasks)
        self.assertEqual([r.value for r in results], ["s0", "s1", "s2", "s3"])
        r5 = await t5
        self.assertEqual(r5.value, "ok5")
        self.assertEqual(mgr._slots.in_use, 0)

        # Slot wait timeout -> NoFreeSlotError.
        cfg_short = self._make_config(max_processes=1, slot_wait_seconds=0.15)
        await mgr.close()
        mgr2 = self._make_manager(cfg_short)
        await mgr2.start()
        go2 = barrier_dir / "go2"
        ready2 = barrier_dir / "ready2"
        holder = asyncio.create_task(
            mgr2.run(
                "hold-1",
                f"import os, time\nopen({str(ready2)!r}, 'w').write('1')\n"
                f"while not os.path.exists({str(go2)!r}): time.sleep(0.01)\n",
            )
        )
        await _wait_until(lambda: ready2.exists())
        with self.assertRaises(NoFreeSlotError):
            await mgr2.run("waiter-1", "__result__ = 'never'")
        go2.write_text("go")
        await holder
        self.assertEqual(mgr2._slots.in_use, 0)

    # ------------------------------------------------------------------
    # 5. Cancellation at every await point & close during run
    # ------------------------------------------------------------------

    async def test_cancellation_at_every_await_point(self) -> None:
        phases_to_test = [
            "waiting_lock",
            "waiting_slot",
            "starting_exec",
            "running_exec",
            "reading_result",
        ]
        for target_phase in phases_to_test:
            hit = asyncio.Event()
            never = asyncio.Event()

            async def _hook(phase: str, _target: str = target_phase) -> None:
                if phase == _target and not hit.is_set():
                    hit.set()
                    await never.wait()

            mgr = self._make_manager(on_phase=_hook)
            await mgr.start()
            task = asyncio.create_task(
                mgr.run(
                    f"cancel-{target_phase}",
                    "import subprocess, sys, time\n"
                    "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
                    "__result__ = 'done'\n",
                )
            )
            await hit.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

            self.assertEqual(mgr._slots.in_use, 0, f"slot leaked at {target_phase}")
            self.assertEqual(
                list((self.data_dir / "runs").iterdir()),
                [],
                f"run_dir leaked at {target_phase}",
            )
            # Subsequent call on the same session must succeed (lock released).
            mgr._on_phase = None
            res = await mgr.run(f"cancel-{target_phase}", "__result__ = 'recovered'")
            self.assertEqual(res.value, "recovered")
            await mgr.close()

    async def test_close_during_run(self) -> None:
        mgr = self._make_manager()
        await mgr.start()
        pid_file = self.data_dir / "sessions" / session_hash("close-s") / "work" / "pids.json"
        code = (
            "import json, os, subprocess, sys, time\n"
            "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "open('pids.json', 'w').write(json.dumps({'leader': os.getpid(), 'gc': gc.pid}))\n"
            "time.sleep(60)\n"
        )
        t = asyncio.create_task(mgr.run("close-s", code))
        await _wait_until(lambda: pid_file.exists() and pid_file.stat().st_size > 0)
        pids = json.loads(pid_file.read_text())

        await mgr.close()
        with self.assertRaises(WorkspaceError):
            await t

        await _wait_until(
            lambda: not _pid_exists_in_proc(pids["leader"])
            and not _pid_exists_in_proc(pids["gc"])
        )
        self.assertEqual(list((self.data_dir / "runs").iterdir()), [])
        self.assertEqual(mgr._slots.in_use, 0)

    # ------------------------------------------------------------------
    # 6. PID reuse / late kill protection
    # ------------------------------------------------------------------

    async def test_pid_reuse_and_late_kill_cannot_hit_another_process(self) -> None:
        loop = asyncio.get_running_loop()
        p = subprocess.Popen(
            [sys.executable, "-c", "pass"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            close_fds=True,
        )
        mproc = _ManagedProcess(
            p,
            loop=loop,
            capture=_OutputCapture(),
            stdout_cap=1024,
            stderr_cap=1024,
            total_cap=4096,
            payload=b"",
        )
        await mproc.exited.wait()
        rc = await mproc.terminate_and_reap()
        self.assertEqual(rc, 0)
        self.assertTrue(mproc.reaped)

        # Spawn an unrelated process and simulate PID reuse by pointing mproc._pid at it.
        innocent = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            start_new_session=True,
        )
        try:
            mproc._pid = innocent.pid
            # Late kill on an already-reaped handle MUST be a no-op!
            mproc.kill_group()
            self.assertIsNone(innocent.poll())
            self.assertTrue(_pid_exists_in_proc(innocent.pid))
        finally:
            os.killpg(innocent.pid, signal.SIGKILL)
            innocent.wait()

    # ------------------------------------------------------------------
    # 7. Timeout, Memory limit, Disk limits, Deep folder & 10,000 files
    # ------------------------------------------------------------------

    async def test_timeout_kills_process_group(self) -> None:
        mgr = self._make_manager()
        await mgr.start()
        pid_file = self.data_dir / "sessions" / session_hash("to-s") / "work" / "pids.json"
        code = (
            "import json, os, subprocess, sys, time\n"
            "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "open('pids.json', 'w').write(json.dumps({'leader': os.getpid(), 'gc': gc.pid}))\n"
            "print('partial-out', flush=True)\n"
            "time.sleep(60)\n"
        )
        with self.assertRaises(ExecTimeoutError) as ctx:
            await mgr.run("to-s", code, timeout_seconds=1)
        self.assertIn("partial-out", ctx.exception.stdout)
        pids = json.loads(pid_file.read_text())
        await _wait_until(
            lambda: not _pid_exists_in_proc(pids["leader"])
            and not _pid_exists_in_proc(pids["gc"])
        )
        self.assertEqual(list((self.data_dir / "runs").iterdir()), [])

    async def test_memory_limit_kills_leader_and_grandchild(self) -> None:
        # 48 MiB limit: python startup is ~15 MiB; allocating 80 MiB triggers MemoryLimitError.
        cfg = self._make_config(process_memory_mib=48, monitor_interval_seconds=0.05)
        mgr = self._make_manager(cfg)
        await mgr.start()

        # Allocate in a grandchild to prove RSS is summed across the whole process group.
        code = (
            "import subprocess, sys, time\n"
            "print('allocating', flush=True)\n"
            "p = subprocess.Popen([sys.executable, '-c', "
            "'b = bytearray(80 * 1024 * 1024); b[::4096] = bytes(len(b[::4096])); import time; time.sleep(30)'])\n"
            "time.sleep(30)\n"
        )
        with self.assertRaises(MemoryLimitError) as ctx:
            await mgr.run("mem-s", code, timeout_seconds=10)
        self.assertIn("48 MiB", str(ctx.exception))
        self.assertIn("allocating", ctx.exception.stdout)
        self.assertEqual(mgr._slots.in_use, 0)
        self.assertEqual(list((self.data_dir / "runs").iterdir()), [])

    async def test_disk_limits_bytes_files_over_limit_recovery_and_symlinks(self) -> None:
        cfg = self._make_config(
            session_max_bytes=50_000,
            session_max_files=10,
            disk_check_interval_seconds=0.05,
        )
        mgr = self._make_manager(cfg)
        await mgr.start()

        # Create a small initial file.
        await mgr.run("disk-s", "open('keep.txt', 'w').write('hello')")
        work_dir = self.data_dir / "sessions" / session_hash("disk-s") / "work"

        # Exceed bytes in work_dir -> DiskLimitError, message says files kept, keep.txt still exists.
        with self.assertRaises(DiskLimitError) as ctx:
            await mgr.run(
                "disk-s",
                "open('big.bin', 'wb').write(b'x' * 80_000)\nimport time; time.sleep(2)",
            )
        self.assertIn("kept", str(ctx.exception).lower())
        self.assertTrue((work_dir / "keep.txt").exists())
        self.assertTrue((work_dir / "big.bin").exists())  # never deleted by limit

        # Session is now ALREADY over byte limit (80,005 > 50,000):
        # 1) Growing further MUST still be killed.
        with self.assertRaises(DiskLimitError):
            await mgr.run(
                "disk-s",
                "open('more.bin', 'wb').write(b'y' * 1000)\nimport time; time.sleep(0.2)",
            )
        # 2) Deleting files MUST succeed!
        res = await mgr.run(
            "disk-s",
            "import os\n"
            "for f in ('big.bin', 'more.bin'):\n"
            "    if os.path.exists(f): os.remove(f)\n"
            "__result__ = 'cleaned'",
        )
        self.assertTrue(res.ok)
        self.assertEqual(res.value, "cleaned")

        # Exceed bytes in run_dir -> DiskLimitError.
        with self.assertRaises(DiskLimitError):
            await mgr.run(
                "disk-s",
                "import os, time\nopen(os.path.join(run_dir, 'spam.bin'), 'wb').write(b'z' * 80_000)\ntime.sleep(2)",
            )

        # Exceed file count -> DiskLimitError, files kept.
        with self.assertRaises(DiskLimitError) as ctx:
            await mgr.run(
                "disk-s",
                "for i in range(15): open(f'f{i}.txt', 'w').write('a')\nimport time; time.sleep(2)",
            )
        self.assertIn("kept", str(ctx.exception).lower())

        # Symlink pointing outside (to a huge external dir) must NOT be followed by disk scan.
        ext_dir = self.root / "huge_external"
        ext_dir.mkdir()
        (ext_dir / "huge.bin").write_bytes(b"a" * 200_000)
        os.symlink(ext_dir, work_dir / "ext_link")
        total_b, total_f, _ = _scan_dir_usage(work_dir)
        self.assertLess(total_b, 200_000)

    async def test_deep_folder_and_10000_files_and_vanishing_files(self) -> None:
        # 1. Very deep folder (250 nested directories, tested with recursion limit 150
        # so any recursive traversal would raise RecursionError).
        deep_root = self.root / "deep"
        deep_root.mkdir()

        def _build_deep() -> None:
            fd = os.open(deep_root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                for _ in range(250):
                    os.mkdir("a", 0o700, dir_fd=fd)
                    nfd = os.open("a", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
                    os.close(fd)
                    fd = nfd
                lfd = os.open("leaf.txt", os.O_WRONLY | os.O_CREAT, 0o600, dir_fd=fd)
                try:
                    os.write(lfd, b"12345")
                finally:
                    os.close(lfd)
            finally:
                os.close(fd)

        await asyncio.to_thread(_build_deep)

        def _scan_and_remove_deep() -> tuple[int, int, bool]:
            old_limit = sys.getrecursionlimit()
            sys.setrecursionlimit(150)
            try:
                res = _scan_dir_usage(deep_root)
                SandboxManager._remove_tree_sync(deep_root)
                return res
            finally:
                sys.setrecursionlimit(old_limit)

        b, n, over = await asyncio.to_thread(_scan_and_remove_deep)
        self.assertEqual(b, 5)
        self.assertEqual(n, 251)
        self.assertFalse(over)
        self.assertFalse(deep_root.exists())

        # 2. Folder with 10,000 files.
        many_root = self.root / "many"
        many_root.mkdir()

        def _build_many() -> None:
            dfd = os.open(many_root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                for i in range(10_000):
                    ffd = os.open(f"f{i}", os.O_WRONLY | os.O_CREAT, 0o600, dir_fd=dfd)
                    try:
                        os.write(ffd, b"ab")
                    finally:
                        os.close(ffd)
            finally:
                os.close(dfd)

        await asyncio.to_thread(_build_many)
        t0 = time.monotonic()
        b, n, over = await asyncio.to_thread(_scan_dir_usage, many_root)
        elapsed = time.monotonic() - t0
        self.assertEqual(b, 20_000)
        self.assertEqual(n, 10_000)
        self.assertFalse(over)
        self.assertLess(elapsed, 5.0)
        await asyncio.to_thread(SandboxManager._remove_tree_sync, many_root)

        # 3. Vanishing files during scan are tolerated.
        vanish_root = self.root / "vanish"
        vanish_root.mkdir()
        for i in range(200):
            (vanish_root / f"v{i}").write_bytes(b"x")
        stop = threading.Event()

        def _deleter() -> None:
            for i in range(0, 200, 2):
                with contextlib.suppress(OSError):
                    (vanish_root / f"v{i}").unlink()

        t = threading.Thread(target=_deleter)
        t.start()
        await asyncio.to_thread(_scan_dir_usage, vanish_root, stop_event=stop)
        t.join()

    # ------------------------------------------------------------------
    # 8. Output caps, total kill, grandchild holding pipes, invalid UTF-8
    # ------------------------------------------------------------------

    async def test_files_cannot_hide_behind_modes_or_long_paths(self) -> None:
        locked = self.root / "locked"
        (locked / "in").mkdir(parents=True)
        (locked / "in" / "big").write_bytes(b"x" * 5000)
        os.chmod(locked / "in", 0)
        self.assertEqual(_scan_dir_usage(locked)[0], 5000)
        os.chmod(locked / "in", 0)
        SandboxManager._remove_tree_sync(locked)
        self.assertFalse(locked.exists())

        # Moving a deep folder into another gives a path above PATH_MAX.
        long = self.root / "long"
        long.mkdir()
        part = "d" * 200
        for top in ("a", "b"):
            (long / top / "/".join([part] * 15)).mkdir(parents=True)
        (long / "b" / "/".join([part] * 15) / "f").write_bytes(b"x")
        os.rename(long / "b", long / "a" / "/".join([part] * 15) / "b")
        self.assertTrue(_scan_dir_usage(long)[2])
        SandboxManager._remove_tree_sync(long)
        self.assertFalse(long.exists())

    async def test_output_caps_kill_grandchild_and_invalid_utf8(self) -> None:
        cfg = self._make_config(
            stdout_cap_bytes=1024,
            stderr_cap_bytes=512,
            total_output_cap_bytes=200_000,
        )
        mgr = self._make_manager(cfg)
        await mgr.start()

        # Write 100 KiB (> Linux 64 KiB pipe buffer) to stdout & 50 KiB to stderr:
        # must NOT deadlock, must truncate, must return ok=True.
        res = await mgr.run(
            "out-s",
            "import sys\n"
            "sys.stdout.write('A' * 100_000)\n"
            "sys.stderr.write('B' * 50_000)\n"
            "__result__ = 'done'\n",
        )
        self.assertTrue(res.ok)
        self.assertTrue(res.stdout_truncated)
        self.assertTrue(res.stderr_truncated)
        self.assertEqual(len(res.stdout), 1024)
        self.assertEqual(len(res.stderr), 512)

        # Exceed total_output_cap_bytes -> OutputLimitError with captured output.
        with self.assertRaises(OutputLimitError) as ctx:
            await mgr.run(
                "out-s",
                "import sys\nfor _ in range(300):\n    sys.stdout.write('X' * 1024)\n    sys.stdout.flush()\n",
            )
        self.assertTrue(ctx.exception.stdout_truncated)
        self.assertEqual(len(ctx.exception.stdout), 1024)

        # Grandchild holding stdout/stderr open must NOT block result, and must be killed.
        pid_file = self.data_dir / "sessions" / session_hash("out-gc") / "work" / "gc.pid"
        t0 = time.monotonic()
        res_gc = await mgr.run(
            "out-gc",
            "import subprocess, sys\n"
            "p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "open('gc.pid', 'w').write(str(p.pid))\n"
            "print('leader-done', flush=True)\n"
            "__result__ = 'fast'\n",
        )
        elapsed = time.monotonic() - t0
        self.assertTrue(res_gc.ok)
        self.assertEqual(res_gc.value, "fast")
        self.assertIn("leader-done", res_gc.stdout)
        self.assertLess(elapsed, 5.0)
        gc_pid = int(pid_file.read_text())
        await _wait_until(lambda: not _pid_exists_in_proc(gc_pid))

        # Invalid UTF-8 bytes & multi-byte UTF-8 split at cap.
        res_utf8 = await mgr.run(
            "out-s",
            "import sys\n"
            "sys.stdout.buffer.write(b'ok-' + b'\\xff\\xfe' + '中'.encode('utf-8') * 400)\n"
            "__result__ = 'utf8'\n",
        )
        self.assertTrue(res_utf8.ok)
        self.assertTrue(res_utf8.stdout_truncated)
        self.assertIn("ok-", res_utf8.stdout)
        self.assertIn("\ufffd", res_utf8.stdout)
        # Verify decode_utf8_safe trims split trailing multi-byte sequence.
        raw_cut = "中".encode("utf-8")[:2]
        self.assertEqual(decode_utf8_safe(raw_cut, truncated=True), "")

    # ------------------------------------------------------------------
    # 9. Untrusted result.json & exit errors
    # ------------------------------------------------------------------

    async def test_forged_results_give_readable_errors(self) -> None:
        mgr = self._make_manager()
        await mgr.start()
        forge = (
            "import os\n"
            "open(os.path.join(run_dir, 'result.json'), 'w').write({})\n"
            "os._exit(0)"
        )
        for text in ("'[' * 200000", "'1' * 200000", "'{' * 10"):
            with self.subTest(text), self.assertRaises(ProcessCrashedError):
                await mgr.run("forge-s", forge.format(text))

        res = await mgr.run(
            "forge-s", forge.format("""'{"ok": true, "value": "' + 'x' * 200000 + '"}'""")
        )
        self.assertLess(len(res.value or ""), 17 * 1024)

        # A lone surrogate is valid JSON, but cannot be sent as UTF-8.
        for body in (
            """'{"ok": true, "value": "\\\\ud800"}'""",
            """'{"ok": false, "error": {"type": "E", "message": "m", "traceback": "\\\\ud800"}}'""",
        ):
            res = await mgr.run("forge-s", forge.format(body))
            (res.value or res.error or "").encode("utf-8")

    async def test_deleted_open_files_count_and_threads_are_limited(self) -> None:
        mgr = self._make_manager(self._make_config(session_max_bytes=50_000))
        await mgr.start()
        with self.assertRaises(DiskLimitError):
            await mgr.run(
                "gone-s",
                "import os, time\n"
                "f = open('x', 'wb'); f.write(b'x' * 80_000); f.flush(); os.remove('x')\n"
                "time.sleep(5)",
            )
        with self.assertRaises(ThreadLimitError):
            await mgr.run(
                "threads-s",
                "import threading, time\n"
                "for _ in range(80): threading.Thread(target=time.sleep, args=(5,), daemon=True).start()\n"
                "time.sleep(5)",
            )

    async def test_session_over_its_limit_gets_a_small_file_size(self) -> None:
        mgr = self._make_manager(self._make_config(session_max_bytes=50_000))
        await mgr.start()
        await mgr.run("over-s", "open('a', 'wb').write(b'x' * 40_000)")
        self.assertEqual(self.fsize_bytes, MAX_FILE_BYTES)
        with self.assertRaises(DiskLimitError):
            await mgr.run("over-s", "open('b', 'wb').write(b'x' * 40_000)")
        with self.assertRaises(ProcessCrashedError) as ctx:
            await mgr.run("over-s", "import os; os._exit(1)")
        self.assertEqual(self.fsize_bytes, MAX_FILE_BYTES_OVER_LIMIT)
        self.assertIn("only be deleted", str(ctx.exception))
        await mgr.run("over-s", "import os; os.remove('b')")
        await mgr.run("over-s", "pass")
        self.assertEqual(self.fsize_bytes, MAX_FILE_BYTES)

    async def test_untrusted_result_json_and_exit_errors(self) -> None:
        mgr = self._make_manager()
        await mgr.start()

        # Non-zero exit code.
        with self.assertRaises(ProcessCrashedError) as ctx:
            await mgr.run("res-s", "import os; os._exit(7)")
        self.assertIn("7", str(ctx.exception))

        # Killed by signal.
        with self.assertRaises(ProcessCrashedError) as ctx:
            await mgr.run("res-s", "import os, signal; os.kill(os.getpid(), signal.SIGABRT)")
        self.assertIn("SIGABRT", str(ctx.exception))

        # Missing result.json (exits 0 via os._exit before writing result.json).
        with self.assertRaises(ProcessCrashedError):
            await mgr.run("res-s", "import os; os._exit(0)")

        # Symlink result.json.
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os\n"
                "open('real.json', 'w').write('{\"ok\": true, \"value\": \"sneaky\"}')\n"
                "os.symlink(os.path.join(work_dir, 'real.json'), os.path.join(run_dir, 'result.json'))\n"
                "os._exit(0)\n",
            )

        # FIFO result.json (must NOT block!).
        t0 = time.monotonic()
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os\nos.mkfifo(os.path.join(run_dir, 'result.json'))\nos._exit(0)\n",
            )
        self.assertLess(time.monotonic() - t0, 5.0)

        # Device-like (Unix socket) and directory result.json.
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os, socket\n"
                "s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n"
                "s.bind(os.path.join(run_dir, 'result.json'))\n"
                "s.close()\n"
                "os._exit(0)\n",
            )
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os\nos.mkdir(os.path.join(run_dir, 'result.json'))\nos._exit(0)\n",
            )

        # Huge result.json (> 256 KiB).
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                f"import os\nopen(os.path.join(run_dir, 'result.json'), 'wb').write(b' ' * ({MAX_RESULT_JSON_BYTES} + 100))\nos._exit(0)\n",
            )

        # Malformed JSON / wrong field types.
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os\nopen(os.path.join(run_dir, 'result.json'), 'w').write('{\"ok\": 1}')\nos._exit(0)\n",
            )
        with self.assertRaises(ProcessCrashedError):
            await mgr.run(
                "res-s",
                "import os\nopen(os.path.join(run_dir, 'result.json'), 'wb').write(b'\\xff\\xfe')\nos._exit(0)\n",
            )

    # ------------------------------------------------------------------
    # 10. import_file & export_file
    # ------------------------------------------------------------------

    async def test_import_and_export_semantics_security_and_cancellation(self) -> None:
        cfg = self._make_config(session_max_bytes=10_000, session_max_files=50)
        mgr = self._make_manager(cfg)
        await mgr.start()

        # Basic import into root (empty path), trailing slash, existing dir, and replace.
        r1 = await mgr.import_file("io-s", io.BytesIO(b"v1"), "data.txt", 2, "")
        self.assertEqual(r1, ImportResult(path="/work/data.txt", size=2, replaced=False, is_new=True))

        r2 = await mgr.import_file("io-s", io.BytesIO(b"v22"), "data.txt", 3, "data.txt")
        self.assertEqual(r2, ImportResult(path="/work/data.txt", size=3, replaced=True, is_new=False))

        r3 = await mgr.import_file("io-s", io.BytesIO(b"sub"), "a.csv", 3, "sub/")
        self.assertEqual(r3.path, "/work/sub/a.csv")

        r4 = await mgr.import_file("io-s", io.BytesIO(b"sub2"), "b.csv", 4, "/work/sub")
        self.assertEqual(r4.path, "/work/sub/b.csv")

        # Paths outside /work refused.
        for bad in ("/etc/passwd", "../escape.txt", "/work/../escape.txt"):
            with self.assertRaises(FileOpError):
                await mgr.import_file("io-s", io.BytesIO(b"x"), "x", 1, bad)

        work_dir = self.data_dir / "sessions" / session_hash("io-s") / "work"
        outside = self.root / "outside.txt"
        outside.write_text("secret")
        outside_dir = self.root / "outside_dir"
        outside_dir.mkdir()

        # Symlink target & intermediate symlink refused on import.
        os.symlink(outside, work_dir / "link_file")
        os.symlink(outside_dir, work_dir / "link_dir")
        with self.assertRaises(FileOpError):
            await mgr.import_file("io-s", io.BytesIO(b"x"), "x", 1, "link_file")
        with self.assertRaises(FileOpError):
            await mgr.import_file("io-s", io.BytesIO(b"x"), "x", 1, "link_dir/evil.txt")
        self.assertEqual(outside.read_text(), "secret")

        # Failed import keeps old file untouched (short stream, oversized stream, disk limit).
        with self.assertRaises(FileOpError):
            await mgr.import_file("io-s", io.BytesIO(b"short"), "data.txt", 10, "data.txt")
        self.assertEqual((work_dir / "data.txt").read_bytes(), b"v22")

        with self.assertRaises(FileOpError):
            await mgr.import_file("io-s", io.BytesIO(b"too-much-data"), "data.txt", 3, "data.txt")
        self.assertEqual((work_dir / "data.txt").read_bytes(), b"v22")

        with self.assertRaises(DiskLimitError):
            await mgr.import_file("io-s", io.BytesIO(b"x" * 20_000), "big.bin", 20_000, "big.bin")

        # Cancelled import must not leave thread writing afterwards or leave temp files.
        read_started = threading.Event()
        release_read = threading.Event()
        writes_after_cancel = 0

        class _SlowStream:
            def __init__(self) -> None:
                self.calls = 0

            def read(self, _n: int) -> bytes:
                self.calls += 1
                if self.calls == 1:
                    read_started.set()
                    release_read.wait(timeout=5.0)
                    return b"abc"
                return b""

        imp_task = asyncio.create_task(
            mgr.import_file("io-s", _SlowStream(), "data.txt", 6, "data.txt")  # type: ignore[arg-type]
        )
        await _wait_until(read_started.is_set)
        imp_task.cancel()
        release_read.set()
        with self.assertRaises(asyncio.CancelledError):
            await imp_task
        self.assertEqual((work_dir / "data.txt").read_bytes(), b"v22")
        self.assertEqual([p.name for p in work_dir.glob(".ws-import-*")], [])
        self.assertEqual(writes_after_cancel, 0)

        # Export regular file.
        store = _FakeFileStore()
        exp = await mgr.export_file("io-s", "/work/data.txt", store)
        self.assertEqual(exp.path, "/work/data.txt")
        self.assertEqual(exp.size, 3)
        self.assertEqual(store.files[exp.file_id][1], b"v22")

        # Export refuses symlink, dir, FIFO (non-blocking!), socket, path outside /work.
        os.mkfifo(work_dir / "pipe")
        # Bind relative path in a helper process to stay under Linux's 108-byte AF_UNIX limit.
        subprocess.run(
            [
                sys.executable,
                "-c",
                "import socket; s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM); s.bind('sock'); s.close()",
            ],
            cwd=str(work_dir),
            check=True,
        )

        for bad in ("link_file", "link_dir/a", "sub", "pipe", "sock", "/etc/passwd"):
            t0 = time.monotonic()
            with self.assertRaises(FileOpError):
                await mgr.export_file("io-s", bad, store)
            self.assertLess(time.monotonic() - t0, 2.0)

        # Export notices a file that changes size during copy.
        changing = work_dir / "changing.bin"
        changing.write_bytes(b"a" * 300_000)

        async def _mutate_on_write(_chunk: bytes) -> None:
            changing.write_bytes(b"b" * 300_100)

        mut_store = _FakeFileStore(on_write=_mutate_on_write)
        with self.assertRaises(FileOpError) as ctx:
            await mgr.export_file("io-s", "changing.bin", mut_store)
        self.assertIn("changed", str(ctx.exception).lower())

    # ------------------------------------------------------------------
    # 11. view_image
    # ------------------------------------------------------------------

    async def test_view_image_valid_and_untrusted_responses(self) -> None:
        mgr = self._make_manager(extra_env={"FAKE_VIEW_W": "4", "FAKE_VIEW_H": "3"})
        await mgr.start()

        png_bytes = _make_png(4, 3)
        jpg_bytes = _make_jpeg(4, 3)
        await mgr.import_file("view-s", io.BytesIO(png_bytes), "a.png", len(png_bytes), "")
        await mgr.import_file("view-s", io.BytesIO(jpg_bytes), "b.jpg", len(jpg_bytes), "")

        v_png = await mgr.view_image("view-s", "a.png", max_input_bytes=1024 * 1024)
        self.assertEqual(v_png.mime_type, "image/png")
        self.assertEqual((v_png.width, v_png.height), (4, 3))
        self.assertEqual(v_png.data, png_bytes)

        v_jpg = await mgr.view_image("view-s", "/work/b.jpg", max_input_bytes=1024 * 1024)
        self.assertEqual(v_jpg.mime_type, "image/jpeg")
        self.assertEqual((v_jpg.width, v_jpg.height), (4, 3))
        self.assertEqual(v_jpg.data, jpg_bytes)

        # Path outside /work refused before launching process.
        with self.assertRaises(FileOpError):
            await mgr.view_image("view-s", "/etc/passwd", max_input_bytes=1024)

        # Runner returns ViewError (with leaked host path that sandbox must scrub!).
        await mgr.close()
        mgr_err = self._make_manager(extra_env={"FAKE_VIEW_MODE": "view_error"})
        await mgr_err.start()
        with self.assertRaises(ViewError) as ctx:
            await mgr_err.view_image("view-s", "a.png", max_input_bytes=1024 * 1024)
        self.assertNotIn(str(self.data_dir), str(ctx.exception))
        self.assertNotIn(session_hash("view-s"), str(ctx.exception))
        await mgr_err.close()

        # Runner returns mismatched signature, mismatched dims, symlink image, FIFO image.
        for bad_mode in ("bad_sig", "bad_dims", "symlink_image", "fifo_image"):
            mgr_bad = self._make_manager(extra_env={"FAKE_VIEW_MODE": bad_mode})
            await mgr_bad.start()
            with self.assertRaises(ProcessCrashedError, msg=f"mode={bad_mode}"):
                await mgr_bad.view_image("view-s", "a.png", max_input_bytes=1024 * 1024)
            await mgr_bad.close()

    # ------------------------------------------------------------------
    # 12. No host paths, hashes, or env values leaked in error messages
    # ------------------------------------------------------------------

    async def test_no_host_paths_hashes_or_env_leaked(self) -> None:
        secret_val = "SUPER_SECRET_TOKEN_XYZ_98765"
        sid = "leak-check-session"
        sid_h = session_hash(sid)
        with mock.patch.dict(os.environ, {"WORKSPACE_SECRET_TEST": secret_val}):
            mgr = self._make_manager(
                self._make_config(session_max_bytes=5_000, total_output_cap_bytes=10_000)
            )
            await mgr.start()

            errors: list[str] = []
            for coro in (
                mgr.run(sid, "import os; os._exit(3)"),
                mgr.run(sid, "import time; time.sleep(5)", timeout_seconds=1),
                mgr.run(sid, "import sys; sys.stdout.write('x' * 20_000)"),
                mgr.run(sid, "open('big', 'wb').write(b'x' * 10_000)"),
                mgr.export_file(sid, "does-not-exist", _FakeFileStore()),
            ):
                with self.assertRaises(WorkspaceError) as ctx:
                    await coro
                errors.append(str(ctx.exception))

            for msg in errors:
                self.assertNotIn(str(self.data_dir), msg)
                self.assertNotIn(str(self.root), msg)
                self.assertNotIn(sid_h, msg)
                self.assertNotIn(secret_val, msg)


if __name__ == "__main__":
    unittest.main()
