"""End-to-end tests for the workspace microVM plugin against real KVM microVMs.

Run inside the built container (after `./plugins/workspace/build.sh`):

    docker run --rm --name weftline-workspace-test \
      --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
      --cap-drop ALL --security-opt no-new-privileges \
      --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
      --memory 4g --memory-swap 4g --pids-limit 512 --cpus 4 \
      -v weftline-workspace-test-msb:/msb \
      weftline-workspace python -m unittest -v /app/test_workspace.py
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import errno
import hashlib
import io
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import unittest
import uuid
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import mock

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
from microsandbox import Sandbox, SandboxNotFoundError, SandboxStatus

import sandbox

from files import (
    FileStore,
    FileStoreConfig,
    StorageFullError,
)
from sandbox import (
    ACTIVE_STATUSES,
    ExecTimeoutError,
    HelperError,
    NoFreeSlotError,
    OutputLimitError,
    SandboxConfig,
    SandboxManager,
    SessionPreemptedError,
    VmCrashedError,
    WorkspaceError,
    _list_all_sandboxes,
    _sdk_calls,
    vm_name,
)
from server import _format_output_limit, create_app
from web import MAX_REPLY_BYTES


def _find_vm_pids(name: str) -> list[int]:
    """Find host PIDs of `msb machine --name <name>` via /proc."""
    pids: list[int] = []
    target_bytes = name.encode("utf-8")
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            cmdline = Path(f"/proc/{entry}/cmdline").read_bytes()
        except OSError:
            continue
        parts = cmdline.split(b"\x00")
        if b"machine" in parts and target_bytes in parts:
            pids.append(int(entry))
    return pids


async def _wait_until(
    predicate: Any, *, timeout: float = 10.0, interval: float = 0.05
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


async def _cleanup_vms(names: list[str]) -> None:
    for name in names:
        with contextlib.suppress(Exception):
            sb = await Sandbox.get(name)
            status = await sb.status()
            if status in ACTIVE_STATUSES:
                with contextlib.suppress(Exception):
                    await sb.kill(timeout=3.0)
            await Sandbox.remove(name)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _container_ipv4() -> str:
    ip = socket.gethostbyname(socket.gethostname())
    if ip.startswith("127."):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            try:
                sock.connect(("192.0.2.1", 80))
                ip = sock.getsockname()[0]
            except OSError:
                pass
    return ip


def _raises(exc: Exception) -> Any:
    def call(*_: Any, **__: Any) -> None:
        raise exc

    return call


class WorkspaceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.base_cfg = SandboxConfig.from_env()
        self.run_prefix = f"t-{uuid.uuid4().hex[:8]}"
        self.created_vms: list[str] = []

    def _sid(self, label: str) -> str:
        sid = f"{self.run_prefix}-{label}"
        name = vm_name(sid)
        if name not in self.created_vms:
            self.created_vms.append(name)
        return sid

    async def _start_server(self, port: int) -> asyncio.subprocess.Process:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "/app/server.py",
            env={**os.environ, "WORKSPACE_PORT": str(port)},
            stderr=asyncio.subprocess.DEVNULL,
        )

        def listening() -> bool:
            with socket.socket() as sock:
                return sock.connect_ex(("127.0.0.1", port)) == 0

        await _wait_until(listening, timeout=30.0)
        return proc

    async def asyncTearDown(self) -> None:
        await _cleanup_vms(self.created_vms)

    async def test_01_files_persist_across_events(self) -> None:
        sid = self._sid("persist")
        name = vm_name(sid)

        cfg = replace(
            self.base_cfg,
            idle_seconds=0.4,
            reap_interval_seconds=0.1,
        )
        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        mgr = SandboxManager(cfg, on_phase=on_phase)
        await mgr.start()
        try:
            # 1. Next call
            r1 = await mgr.run(sid, "printf 'v1' > /work/f1")
            self.assertEqual(r1.exit_code, 0)
            self.assertTrue(r1.vm_is_new)

            r2 = await mgr.run(sid, "cat /work/f1 && printf 'v2' > /work/f2")
            self.assertEqual(r2.stdout, "v1")
            self.assertFalse(r2.vm_is_new)

            # 2. Idle stop (wait for status == STOPPED, no fixed sleep assumption)
            async def is_stopped() -> bool:
                sb = await Sandbox.get(name)
                return await sb.status() == SandboxStatus.STOPPED

            await _wait_until(is_stopped, timeout=6.0)
            r3 = await mgr.run(sid, "cat /work/f1 /work/f2")
            self.assertEqual(r3.stdout, "v1v2")
            self.assertFalse(r3.vm_is_new)

            # 3. Timeout right after writing without sync
            with self.assertRaises(ExecTimeoutError):
                await mgr.run(
                    sid, "printf 'v3' > /work/f3; sleep 10", timeout_seconds=1
                )
            r4 = await mgr.run(sid, "cat /work/f3")
            self.assertEqual(r4.stdout, "v3")
            self.assertFalse(r4.vm_is_new)

            # 4. Cancel right after writing without sync
            r5 = await mgr.run(sid, "printf 'v4' > /work/f4")
            self.assertEqual(r5.exit_code, 0)
            running_ev.clear()
            task = asyncio.create_task(mgr.run(sid, "sleep 20", timeout_seconds=30))
            await asyncio.wait_for(running_ev.wait(), timeout=10.0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            r6 = await mgr.run(sid, "cat /work/f4")
            self.assertEqual(r6.stdout, "v4")
            self.assertFalse(r6.vm_is_new)
        finally:
            await mgr.close()

        # 5. Server process restart: write in a subprocess, then read in a new manager
        script = (
            "import asyncio\n"
            "from sandbox import SandboxConfig, SandboxManager\n"
            "async def go():\n"
            "    m = SandboxManager(SandboxConfig.from_env())\n"
            "    await m.start()\n"
            "    try:\n"
            f"        await m.run({sid!r}, \"printf 'v5' > /work/f5\")\n"
            "    finally:\n"
            "        await m.close()\n"
            "asyncio.run(go())\n"
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            script,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(), timeout=30.0)
        self.assertEqual(proc.returncode, 0, err.decode(errors="replace"))

        mgr2 = SandboxManager(self.base_cfg)
        await mgr2.start()
        try:
            r7 = await mgr2.run(sid, "cat /work/f1 /work/f2 /work/f3 /work/f4 /work/f5")
            self.assertEqual(r7.stdout, "v1v2v3v4v5")
            self.assertFalse(r7.vm_is_new)
        finally:
            await mgr2.close()

    async def test_02_no_lingering_processes_after_timeout_and_cancel(self) -> None:
        sid = self._sid("procs")
        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        mgr = SandboxManager(self.base_cfg, on_phase=on_phase)
        await mgr.start()
        try:
            # Background process holding stdout open does not block command completion.
            t0 = time.monotonic()
            r_bg = await mgr.run(
                sid,
                "sleep 45 & echo $! > /work/bg.pid; echo DONE",
                timeout_seconds=5,
            )
            self.assertEqual(r_bg.exit_code, 0)
            self.assertIn("DONE", r_bg.stdout)
            self.assertLess(time.monotonic() - t0, 4.0)

            r_alive = await mgr.run(
                sid, "kill -0 $(cat /work/bg.pid) && echo ALIVE || echo DEAD"
            )
            self.assertIn("ALIVE", r_alive.stdout)

            # Timeout with SIGTERM trap + background child + setsid child
            nasty_cmd = (
                "trap '' TERM; "
                "sleep 97 & "
                "setsid sleep 98 </dev/null >/dev/null 2>&1 & "
                "sleep 99"
            )
            t_start = time.monotonic()
            with self.assertRaises(ExecTimeoutError):
                await mgr.run(sid, nasty_cmd, timeout_seconds=1)
            self.assertLess(time.monotonic() - t_start, 8.0)

            ps_cmd = (
                "python3 -c 'import glob; "
                'print("\\n".join(open(p,"rb").read().decode(errors="replace") '
                'for p in glob.glob("/proc/[0-9]*/cmdline")))\''
            )
            r_check = await mgr.run(sid, ps_cmd)
            self.assertEqual(r_check.exit_code, 0)
            for marker in ("sleep\x0097", "sleep\x0098", "sleep\x0099", "sleep\x0045"):
                self.assertNotIn(marker, r_check.stdout)

            # Cancel with the same nasty command
            running_ev.clear()
            task = asyncio.create_task(mgr.run(sid, nasty_cmd, timeout_seconds=30))
            await asyncio.wait_for(running_ev.wait(), timeout=10.0)
            t_cancel = time.monotonic()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertLess(time.monotonic() - t_cancel, 8.0)

            r_check2 = await mgr.run(sid, ps_cmd)
            self.assertEqual(r_check2.exit_code, 0)
            for marker in ("sleep\x0097", "sleep\x0098", "sleep\x0099"):
                self.assertNotIn(marker, r_check2.stdout)
        finally:
            await mgr.close()

    async def test_03_cancel_in_every_phase_and_random_moments(self) -> None:
        target_phase: str | None = None
        phase_reached = asyncio.Event()
        gate: asyncio.Event | None = None

        async def on_phase(phase: str) -> None:
            if phase == target_phase:
                phase_reached.set()
                if gate is not None:
                    await gate.wait()

        cfg = replace(self.base_cfg, max_vms=1, slot_wait_seconds=10.0)
        mgr = SandboxManager(cfg, on_phase=on_phase)
        await mgr.start()
        try:
            # 1. Cancel during creating
            sid_create = self._sid("c-create")
            target_phase = "creating"
            phase_reached.clear()
            gate = asyncio.Event()
            t = asyncio.create_task(mgr.run(sid_create, "echo ok"))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            self.assertEqual(len(mgr._slot_holders), 0)

            # Create and stop a VM so we can test `starting`
            sid_main = self._sid("c-main")
            target_phase = None
            gate = None
            r = await mgr.run(sid_main, "printf 'kept' > /work/k")
            self.assertEqual(r.exit_code, 0)
            # Stop it via idle
            state = mgr._sessions[vm_name(sid_main)]
            state.last_used = -1e9
            await mgr._idle_once()
            self.assertEqual(len(mgr._slot_holders), 0)

            # 2. Cancel during starting
            target_phase = "starting"
            phase_reached.clear()
            gate = asyncio.Event()
            t = asyncio.create_task(mgr.run(sid_main, "echo ok"))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            self.assertEqual(len(mgr._slot_holders), 0)

            # 3. Cancel during starting_exec
            target_phase = "starting_exec"
            phase_reached.clear()
            gate = asyncio.Event()
            t = asyncio.create_task(mgr.run(sid_main, "echo ok"))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            self.assertEqual(len(mgr._slot_holders), 0)

            # 4. Cancel during running_exec + second cancel during cleaning_up
            target_phase = "running_exec"
            phase_reached.clear()
            gate = None
            t = asyncio.create_task(mgr.run(sid_main, "sleep 20", timeout_seconds=30))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            target_phase = "cleaning_up"
            phase_reached.clear()
            gate = asyncio.Event()
            t.cancel()
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            # Send a second cancel while cleaning up; cleanup must still finish!
            t.cancel()
            gate.set()
            with self.assertRaises(asyncio.CancelledError):
                await t
            self.assertEqual(len(mgr._slot_holders), 0)

            # 5. Cancel during waiting_lock
            target_phase = "running_exec"
            phase_reached.clear()
            gate = None
            t1 = asyncio.create_task(mgr.run(sid_main, "sleep 20", timeout_seconds=30))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)

            target_phase = "waiting_lock"
            phase_reached.clear()
            gate = asyncio.Event()
            t2 = asyncio.create_task(mgr.run(sid_main, "echo two"))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            t2.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t2
            with contextlib.suppress(SessionPreemptedError, asyncio.CancelledError):
                await t1
            self.assertEqual(len(mgr._slot_holders), 0)

            # 6. Cancel during waiting_slot (max_vms=1)
            sid_other = self._sid("c-other")
            target_phase = "running_exec"
            phase_reached.clear()
            gate = None
            t_hold = asyncio.create_task(
                mgr.run(sid_main, "sleep 20", timeout_seconds=30)
            )
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)

            target_phase = "waiting_slot"
            phase_reached.clear()
            gate = asyncio.Event()
            t_wait = asyncio.create_task(mgr.run(sid_other, "echo wait"))
            await asyncio.wait_for(phase_reached.wait(), timeout=10.0)
            t_wait.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t_wait

            target_phase = None
            gate = None
            t_hold.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t_hold
            self.assertEqual(len(mgr._slot_holders), 0)

            # 7. Random-moment cancels
            rng = random.Random(42)
            for _ in range(4):
                t_rand = asyncio.create_task(
                    mgr.run(sid_main, "sleep 5", timeout_seconds=10)
                )
                await asyncio.sleep(rng.uniform(0.02, 0.6))
                t_rand.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await t_rand

            self.assertEqual(len(mgr._slot_holders), 0)
            # Afterwards the session works and file is intact
            r_final = await mgr.run(sid_main, "cat /work/k")
            self.assertEqual(r_final.exit_code, 0)
            self.assertEqual(r_final.stdout, "kept")
            self.assertEqual(mgr._slot_holders, {vm_name(sid_main)})
        finally:
            await mgr.close()

    async def test_04_preemption_concurrency_and_8_sessions_4_slots(self) -> None:
        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        cfg = replace(self.base_cfg, max_vms=4, slot_wait_seconds=30.0)
        mgr = SandboxManager(cfg, on_phase=on_phase)
        await mgr.start()
        try:
            # 1. Preemption in same session
            sid_p = self._sid("preempt")
            running_ev.clear()
            t_old = asyncio.create_task(mgr.run(sid_p, "sleep 30", timeout_seconds=30))
            await asyncio.wait_for(running_ev.wait(), timeout=10.0)
            t_new = asyncio.create_task(mgr.run(sid_p, "echo WINNER"))

            with self.assertRaises(SessionPreemptedError):
                await t_old
            r_new = await t_new
            self.assertEqual(r_new.exit_code, 0)
            self.assertEqual(r_new.stdout.strip(), "WINNER")

            # 2. Different sessions run at the same time (overlap verified by timestamps)
            sid_a = self._sid("par-a")
            sid_b = self._sid("par-b")
            # Warm both VMs first so boot time doesn't mask overlap
            await asyncio.gather(
                mgr.run(sid_a, "echo a0"),
                mgr.run(sid_b, "echo b0"),
            )
            cmd = (
                "python3 -c 'import time; t0=time.time(); time.sleep(0.5); "
                'print(f"{t0:.4f} {time.time():.4f}")\''
            )
            ra, rb = await asyncio.gather(mgr.run(sid_a, cmd), mgr.run(sid_b, cmd))
            a0, a1 = map(float, ra.stdout.strip().split())
            b0, b1 = map(float, rb.stdout.strip().split())
            self.assertLess(max(a0, b0), min(a1, b1), "sessions did not overlap")

            # 3. 8 sessions making their first call together with 4 slots
            sids = [self._sid(f"burst-{i}") for i in range(8)]
            results = await asyncio.gather(
                *[mgr.run(s, f"echo ok-{i}") for i, s in enumerate(sids)]
            )
            for i, res in enumerate(results):
                self.assertEqual(res.exit_code, 0)
                self.assertEqual(res.stdout.strip(), f"ok-{i}")
                self.assertTrue(res.vm_is_new)
            self.assertLessEqual(len(mgr._slot_holders), 4)
        finally:
            await mgr.close()

        # 4. All slots busy past slot_wait_seconds raises NoFreeSlotError
        busy_ev = asyncio.Event()

        async def on_busy(phase: str) -> None:
            if phase == "running_exec":
                busy_ev.set()

        cfg_tight = replace(self.base_cfg, max_vms=1, slot_wait_seconds=0.3)
        mgr_tight = SandboxManager(cfg_tight, on_phase=on_busy)
        await mgr_tight.start()
        try:
            sid_h = self._sid("slot-hold")
            sid_w = self._sid("slot-wait")
            t_hold = asyncio.create_task(
                mgr_tight.run(sid_h, "sleep 20", timeout_seconds=30)
            )
            await asyncio.wait_for(busy_ev.wait(), timeout=10.0)
            with self.assertRaises(NoFreeSlotError):
                await mgr_tight.run(sid_w, "echo blocked")
            t_hold.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t_hold
        finally:
            await mgr_tight.close()

    async def test_05_idle_stop_and_expiry_race_with_new_call(self) -> None:
        sid = self._sid("race")
        name = vm_name(sid)
        cfg = replace(
            self.base_cfg,
            idle_seconds=0.1,
            expire_seconds=1.0,
            reap_interval_seconds=60.0,
        )
        mgr = SandboxManager(cfg)
        await mgr.start()
        try:
            r0 = await mgr.run(sid, "printf 'alive' > /work/r")
            self.assertEqual(r0.exit_code, 0)

            # Race idle stop against concurrent run()
            for i in range(3):
                st = mgr._sessions.get(name)
                if st is not None:
                    st.last_used = -1e9
                res, _ = await asyncio.gather(
                    mgr.run(sid, f"cat /work/r && echo -{i}"),
                    mgr._idle_once(),
                )
                self.assertEqual(res.exit_code, 0)
                self.assertEqual(res.stdout.strip(), f"alive-{i}")

            # Stop the VM, backdate its activity marker, and race expiry against run()
            st = mgr._sessions[name]
            st.last_used = -1e9
            await mgr._idle_once()
            marker = mgr._activity_dir / name
            old_ts = time.time() - 10.0
            os.utime(marker, (old_ts, old_ts))

            res, _ = await asyncio.gather(
                mgr.run(sid, "echo race-ok"),
                mgr._expire_once(),
            )
            self.assertEqual(res.exit_code, 0)
            self.assertEqual(res.stdout.strip(), "race-ok")

            # Genuine expiry surviving a server restart
            sid_exp = self._sid("expire-restart")
            exp_name = vm_name(sid_exp)
            await mgr.run(sid_exp, "printf 'gone' > /work/old")
        finally:
            await mgr.close()

        # Backdate marker while server is down, then start a new manager
        exp_marker = Path(self.base_cfg.msb_home) / "workspace-activity" / exp_name
        old_ts = time.time() - 10.0
        os.utime(exp_marker, (old_ts, old_ts))

        mgr2 = SandboxManager(cfg)
        await mgr2.start()
        try:
            with self.assertRaises(SandboxNotFoundError):
                await Sandbox.get(exp_name)
            r_fresh = await mgr2.run(
                sid_exp, "test -f /work/old && echo OLD || echo NEW"
            )
            self.assertTrue(r_fresh.vm_is_new)
            self.assertEqual(r_fresh.stdout.strip(), "NEW")
        finally:
            await mgr2.close()

    async def test_06_vm_and_server_sigkill_recovery(self) -> None:
        sid = self._sid("sigkill")
        name = vm_name(sid)
        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        mgr = SandboxManager(self.base_cfg, on_phase=on_phase)
        await mgr.start()
        try:
            # 1. SIGKILL VM while idle
            await mgr.run(sid, "printf 'k1' > /work/k1 && sync")
            pids = _find_vm_pids(name)
            self.assertTrue(pids, f"no VM pid found for {name}")
            for pid in pids:
                os.kill(pid, signal.SIGKILL)

            async def vm_not_running() -> bool:
                sb = await Sandbox.get(name)
                return await sb.status() != SandboxStatus.RUNNING

            await _wait_until(vm_not_running, timeout=5.0)
            r_after_idle_kill = await mgr.run(sid, "cat /work/k1")
            self.assertEqual(r_after_idle_kill.exit_code, 0)
            self.assertEqual(r_after_idle_kill.stdout, "k1")

            # 2. SIGKILL VM during a command
            running_ev.clear()
            t = asyncio.create_task(mgr.run(sid, "sleep 30", timeout_seconds=30))
            await asyncio.wait_for(running_ev.wait(), timeout=10.0)
            pids = _find_vm_pids(name)
            self.assertTrue(pids)
            for pid in pids:
                os.kill(pid, signal.SIGKILL)
            with self.assertRaises(VmCrashedError):
                await t

            r_recover = await mgr.run(sid, "echo RECOVERED")
            self.assertEqual(r_recover.exit_code, 0)
            self.assertEqual(r_recover.stdout.strip(), "RECOVERED")
        finally:
            await mgr.close()

        # 3. Server SIGKILLed during a command, then started again
        sid_srv = self._sid("srv-kill")
        child_code = (
            "import asyncio\n"
            "from sandbox import SandboxConfig, SandboxManager\n"
            "async def main():\n"
            "    ready_to_signal = False\n"
            "    async def on_phase(p):\n"
            "        if ready_to_signal and p == 'running_exec':\n"
            "            print('IN_EXEC', flush=True)\n"
            "    m = SandboxManager(SandboxConfig.from_env(), on_phase=on_phase)\n"
            "    await m.start()\n"
            f"    await m.run({sid_srv!r}, \"printf 'saved' > /work/s && sync\")\n"
            "    ready_to_signal = True\n"
            f"    await m.run({sid_srv!r}, 'sleep 30', timeout_seconds=30)\n"
            "asyncio.run(main())\n"
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            child_code,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        assert proc.stdout is not None
        line = await asyncio.wait_for(proc.stdout.readline(), timeout=20.0)
        self.assertEqual(line.decode().strip(), "IN_EXEC")
        os.kill(proc.pid, signal.SIGKILL)
        await proc.wait()

        mgr2 = SandboxManager(self.base_cfg)
        await mgr2.start()
        try:
            r_srv = await mgr2.run(sid_srv, "cat /work/s")
            self.assertEqual(r_srv.exit_code, 0)
            self.assertEqual(r_srv.stdout, "saved")
        finally:
            await mgr2.close()

    async def test_07_mcp_protocol_dedupe_cancel_token_and_clients(self) -> None:
        port = _free_port()
        token = "test-secret-token-xyz"
        url = f"http://127.0.0.1:{port}/mcp"

        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        mgr = SandboxManager(self.base_cfg, on_phase=on_phase)
        app, _ = create_app(
            self.base_cfg,
            host="127.0.0.1",
            port=port,
            token=token,
            manager=mgr,
        )
        uv_cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        server = uvicorn.Server(uv_cfg)
        srv_task = asyncio.create_task(server.serve())
        await _wait_until(lambda: server.started, timeout=10.0)
        try:
            # 1. Token check: missing and wrong tokens get 401
            async with httpx.AsyncClient() as raw:
                resp_none = await raw.post(url, json={})
                self.assertEqual(resp_none.status_code, 401)
                resp_bad = await raw.post(
                    url, headers={"Authorization": "Bearer wrong"}, json={}
                )
                self.assertEqual(resp_bad.status_code, 401)

            headers = {"Authorization": f"Bearer {token}"}
            sid1 = self._sid("mcp-1")
            sid2 = self._sid("mcp-2")

            # 2. Two MCP clients connected at once
            async with (
                httpx.AsyncClient(headers=headers) as hc1,
                httpx.AsyncClient(headers=headers) as hc2,
                streamable_http_client(url, http_client=hc1) as (r1, w1, _),
                streamable_http_client(url, http_client=hc2) as (r2, w2, _),
                ClientSession(r1, w1) as c1,
                ClientSession(r2, w2) as c2,
            ):
                await asyncio.gather(c1.initialize(), c2.initialize())

                # Schema & description check
                tools = (await c1.list_tools()).tools
                self.assertEqual([t.name for t in tools], ["run", "view"])
                tool = tools[0]
                view_tool = tools[1]
                self.assertTrue(
                    view_tool.annotations and view_tool.annotations.readOnlyHint
                )
                desc = tool.description or ""
                self.assertNotIn("session_id", desc)
                self.assertIn("view", desc)
                self.assertNotIn("export", desc)
                for expected in (
                    "Linux",
                    "Python 3.12",
                    "pandas",
                    "scipy",
                    "matplotlib",
                    "tabulate",
                    "git",
                    "ripgrep",
                    "no network",
                    "/work",
                ):
                    self.assertIn(expected, desc)
                props = tool.inputSchema["properties"]
                self.assertEqual(
                    props["session_id"]["description"], "Filled in by core."
                )
                self.assertNotIn("$ref", str(tool.inputSchema))

                # Call without _meta works; two clients run concurrently
                res1, res2 = await asyncio.gather(
                    c1.call_tool("run", {"session_id": sid1, "command": "echo c1"}),
                    c2.call_tool("run", {"session_id": sid2, "command": "echo c2"}),
                )
                self.assertFalse(res1.isError)
                self.assertIn("c1", res1.content[0].text)
                self.assertFalse(res2.isError)
                self.assertIn("c2", res2.content[0].text)

                # Repeated weftline/call_id runs nothing
                req = CallToolRequest(
                    method="tools/call",
                    params=CallToolRequestParams(
                        name="run",
                        arguments={
                            "session_id": sid1,
                            "command": "echo hit >> /work/hits && wc -l < /work/hits",
                        },
                        _meta={"weftline/call_id": "call-dedupe-1"},
                    ),
                )
                first = await c1.send_request(req, CallToolResult)
                self.assertFalse(first.isError)
                self.assertIn("1", first.content[0].text)

                second = await c1.send_request(req, CallToolResult)
                self.assertTrue(second.isError)
                self.assertIn("Repeated call_id", second.content[0].text)

                check_hits = await c1.call_tool(
                    "run", {"session_id": sid1, "command": "wc -l < /work/hits"}
                )
                self.assertEqual(
                    check_hits.content[0].text.splitlines()[-1].strip(), "1"
                )

                # Cancel through a real MCP client via notifications/cancelled
                running_ev.clear()
                req_id = c1._request_id
                cancel_task = asyncio.create_task(
                    c1.send_request(
                        CallToolRequest(
                            method="tools/call",
                            params=CallToolRequestParams(
                                name="run",
                                arguments={
                                    "session_id": sid1,
                                    "command": (
                                        "setsid sleep 88 </dev/null >/dev/null 2>&1 & "
                                        "sleep 89"
                                    ),
                                    "timeout_seconds": 30,
                                },
                            ),
                        ),
                        CallToolResult,
                    )
                )
                await asyncio.wait_for(running_ev.wait(), timeout=10.0)
                await c1.send_notification(
                    ClientNotification(
                        CancelledNotification(
                            method="notifications/cancelled",
                            params=CancelledNotificationParams(
                                requestId=req_id,
                                reason="run cancelled",
                            ),
                        )
                    )
                )
                with self.assertRaises(Exception):
                    await asyncio.wait_for(cancel_task, timeout=8.0)

                async def sid1_stopped() -> bool:
                    sb = await Sandbox.get(vm_name(sid1))
                    return (
                        await sb.status() == SandboxStatus.STOPPED
                        and vm_name(sid1) not in mgr._slot_holders
                    )

                await _wait_until(sid1_stopped, timeout=8.0)

                after_cancel = await c1.call_tool(
                    "run",
                    {
                        "session_id": sid1,
                        "command": (
                            "python3 -c 'import glob; "
                            'print("\\n".join(open(p,"rb").read().decode(errors="replace") '
                            'for p in glob.glob("/proc/[0-9]*/cmdline")))\''
                        ),
                    },
                )
                self.assertFalse(after_cancel.isError)
                self.assertIn("exit_code: 0", after_cancel.content[0].text)
                self.assertNotIn("sleep\x0088", after_cancel.content[0].text)
                self.assertNotIn("sleep\x0089", after_cancel.content[0].text)
        finally:
            server.should_exit = True
            await srv_task

        # Invalid env var stops server at start
        bad_env = dict(os.environ)
        bad_env["WORKSPACE_VCPUS"] = "0"
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "/app/server.py",
            env=bad_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("WORKSPACE_VCPUS", err.decode(errors="replace"))

    async def test_08_resource_limits_and_edge_case_outputs(self) -> None:
        cfg = replace(
            self.base_cfg,
            memory_mib=256,
            disk_mib=256,
            stdout_cap_bytes=100,
            stderr_cap_bytes=64,
            total_output_cap_bytes=2 * 1024 * 1024,
        )
        mgr = SandboxManager(cfg)
        await mgr.start()
        try:
            sid_bad = self._sid("abuse")
            sid_ok = self._sid("healthy")

            # Warm healthy session
            r_ok0 = await mgr.run(sid_ok, "echo ok0")
            self.assertEqual(r_ok0.stdout.strip(), "ok0")

            # 1. Memory eaten up
            try:
                r_mem = await mgr.run(
                    sid_bad,
                    "python3 -c 'a = bytearray(512 * 1024 * 1024)'",
                    timeout_seconds=15,
                )
                self.assertNotEqual(r_mem.exit_code, 0)
            except VmCrashedError:
                pass
            self.assertEqual((await mgr.run(sid_ok, "echo ok1")).stdout.strip(), "ok1")

            # 2. Disk full
            r_disk = await mgr.run(
                sid_bad,
                "dd if=/dev/zero of=/work/fill bs=1M count=300 2>&1; rc=$?; rm -f /work/fill; exit $rc",
                timeout_seconds=20,
            )
            self.assertNotEqual(r_disk.exit_code, 0)
            self.assertEqual((await mgr.run(sid_ok, "echo ok2")).stdout.strip(), "ok2")

            # 3. Fork bomb
            try:
                r_fork = await mgr.run(
                    sid_bad,
                    "bash -c ':(){ :|:& };:'",
                    timeout_seconds=3,
                )
                self.assertIsInstance(r_fork.exit_code, int)
            except (ExecTimeoutError, VmCrashedError):
                pass
            self.assertEqual((await mgr.run(sid_ok, "echo ok3")).stdout.strip(), "ok3")

            # 4. Endless output -> hits total_output_cap_bytes, reply < 48 KB
            with self.assertRaises(OutputLimitError) as cm:
                await mgr.run(
                    self._sid("endless"), "yes 0123456789", timeout_seconds=15
                )
            reply = _format_output_limit(cm.exception, cfg)
            self.assertLessEqual(len(reply.encode("utf-8")), MAX_REPLY_BYTES)
            self.assertIn("0123456789", cm.exception.stdout)
            self.assertTrue(cm.exception.stdout_truncated)
            self.assertEqual((await mgr.run(sid_ok, "echo ok4")).stdout.strip(), "ok4")

            # 5. Output without newline
            r_nonl = await mgr.run(sid_ok, "printf 'no-newline'")
            self.assertEqual(r_nonl.stdout, "no-newline")

            # 6. Invalid UTF-8 and multi-byte UTF-8 cut at non-aligned byte cap (100)
            r_bad_utf8 = await mgr.run(sid_ok, r"printf '\xff\xfeok'")
            self.assertIn("ok", r_bad_utf8.stdout)
            self.assertIn("\ufffd", r_bad_utf8.stdout)

            r_cut_utf8 = await mgr.run(
                sid_ok, "python3 -c \"print('中' * 100, end='')\""
            )
            self.assertTrue(r_cut_utf8.stdout_truncated)
            self.assertNotIn("\ufffd", r_cut_utf8.stdout)
            self.assertEqual(r_cut_utf8.stdout, "中" * 33)
        finally:
            await mgr.close()

    async def test_09_no_network_and_no_server_env(self) -> None:
        container_ip = _container_ipv4()
        tcp_hits: list[bytes] = []
        udp_hits: list[bytes] = []
        stop_ev = threading.Event()

        tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        tcp_sock.bind(("0.0.0.0", 0))
        tcp_sock.listen(5)
        tcp_sock.settimeout(0.1)
        tcp_port = tcp_sock.getsockname()[1]

        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("0.0.0.0", 0))
        udp_sock.settimeout(0.1)
        udp_port = udp_sock.getsockname()[1]

        def serve_tcp() -> None:
            while not stop_ev.is_set():
                try:
                    conn, _ = tcp_sock.accept()
                    with conn:
                        tcp_hits.append(conn.recv(64))
                except socket.timeout:
                    continue
                except OSError:
                    break

        def serve_udp() -> None:
            while not stop_ev.is_set():
                try:
                    data, _ = udp_sock.recvfrom(512)
                    udp_hits.append(data)
                except socket.timeout:
                    continue
                except OSError:
                    break

        t_tcp = threading.Thread(target=serve_tcp, daemon=True)
        t_udp = threading.Thread(target=serve_udp, daemon=True)
        t_tcp.start()
        t_udp.start()

        os.environ["WORKSPACE_TEST_SECRET"] = "top-secret-canary-999"
        sid = self._sid("iso")
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            probe = (
                "python3 - <<'PY'\n"
                "import os, socket\n"
                f"ip = {container_ip!r}\n"
                f"tport, uport = {tcp_port}, {udp_port}\n"
                "for port in (tport, 80, 53):\n"
                "    try:\n"
                "        s = socket.create_connection((ip, port), timeout=1)\n"
                "        s.sendall(b'TCP_LEAK')\n"
                "        s.close()\n"
                "    except OSError:\n"
                "        pass\n"
                "u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)\n"
                "u.sendto(b'UDP_LEAK', (ip, uport))\n"
                "u.close()\n"
                "try:\n"
                "    socket.getaddrinfo('example.com', 80)\n"
                "    print('DNS_OK')\n"
                "except OSError:\n"
                "    print('DNS_BLOCKED')\n"
                "print('ENV_LEAK' if 'WORKSPACE_TEST_SECRET' in os.environ else 'ENV_CLEAN')\n"
                "PY"
            )
            res = await mgr.run(sid, probe, timeout_seconds=10)
            self.assertEqual(res.exit_code, 0, res.stderr)
            self.assertIn("DNS_BLOCKED", res.stdout)
            self.assertIn("ENV_CLEAN", res.stdout)
            self.assertNotIn("top-secret-canary-999", res.stdout)
            self.assertEqual(tcp_hits, [])
            self.assertEqual(udp_hits, [])
        finally:
            await mgr.close()
            stop_ev.set()
            tcp_sock.close()
            udp_sock.close()
            t_tcp.join(timeout=2.0)
            t_udp.join(timeout=2.0)
            os.environ.pop("WORKSPACE_TEST_SECRET", None)

    async def test_10_cancel_while_vm_boots_leaves_usable_session(self) -> None:
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            for i in range(12):
                sid = self._sid(f"boot-{i}")
                t = asyncio.create_task(mgr.run(sid, "sleep 9"))
                await asyncio.sleep(0.01 + i * 0.02)
                t.cancel()
                began = time.monotonic()
                with self.assertRaises(asyncio.CancelledError):
                    await t
                self.assertLess(time.monotonic() - began, 9.0)
                self.assertEqual(_find_vm_pids(vm_name(sid)), [])
                r = await mgr.run(sid, "echo ok")
                self.assertEqual(r.stdout, "ok\n", f"cancelled in round {i}")
        finally:
            await mgr.close()

    async def test_11_server_killed_while_creating_vm(self) -> None:
        for i in range(5):
            sid = self._sid(f"half-{i}")
            child = (
                "import asyncio, os, signal, threading\n"
                "from sandbox import SandboxConfig, SandboxManager\n"
                "async def on_phase(p):\n"
                "    if p == 'creating':\n"
                f"        threading.Timer({0.01 + i * 0.03}, os.kill,"
                " (os.getpid(), signal.SIGKILL)).start()\n"
                "async def main():\n"
                "    m = SandboxManager(SandboxConfig.from_env(), on_phase=on_phase)\n"
                "    await m.start()\n"
                f"    await m.run({sid!r}, 'sleep 9')\n"
                "asyncio.run(main())\n"
            )
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-c", child, stderr=asyncio.subprocess.DEVNULL
            )
            self.assertEqual(await proc.wait(), -signal.SIGKILL)
            mgr = SandboxManager(self.base_cfg)
            await mgr.start()
            try:
                r = await mgr.run(sid, "echo ok")
                self.assertEqual(r.stdout, "ok\n", f"killed in round {i}")
            finally:
                await mgr.close()

    async def test_12_only_newest_of_three_calls_runs(self) -> None:
        running = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running.set()

        mgr = SandboxManager(self.base_cfg, on_phase=on_phase)
        await mgr.start()
        try:
            sid = self._sid("three")
            a = asyncio.create_task(mgr.run(sid, "sleep 20"))
            await asyncio.wait_for(running.wait(), timeout=15.0)
            b = asyncio.create_task(mgr.run(sid, "touch /work/b-ran"))
            await asyncio.sleep(0.01)
            c = await mgr.run(sid, "ls /work")
            self.assertEqual(c.stdout, "")
            for old in (a, b):
                with self.assertRaises(SessionPreemptedError):
                    await old
        finally:
            await mgr.close()

    async def test_13_endless_background_writer_and_long_command(self) -> None:
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            sid = self._sid("flood")
            r = await mgr.run(sid, "yes & sleep 0.2; echo end >&2", timeout_seconds=10)
            self.assertEqual((r.exit_code, r.stderr), (0, "end\n"))
            with self.assertRaisesRegex(ValueError, "longer than"):
                await mgr.run(sid, "x" * 200_000)
            self.assertIsNotNone(mgr._sessions[vm_name(sid)].sandbox)
        finally:
            await mgr.close()

    async def test_14_session_recovers_when_processes_fill_the_vm(self) -> None:
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            sid = self._sid("full")
            fill = (
                "echo kept > /work/f\n"
                "exec python3 -c 'import subprocess\n"
                "try:\n"
                '    while True: subprocess.Popen(["sleep", "300"],'
                " stdout=-3, stderr=-3)\n"
                "except OSError: pass'"
            )
            await mgr.run(sid, fill, timeout_seconds=60)
            with self.assertRaises(VmCrashedError):
                await mgr.run(sid, "echo never")
            r = await mgr.run(sid, "cat /work/f")
            self.assertEqual((r.exit_code, r.stdout), (0, "kept\n"))
        finally:
            await mgr.close()

    async def test_15_sdk_install_lock_never_blocks_the_server(self) -> None:
        db = Path(self.base_cfg.msb_home) / "db" / "msb.db"

        def query(sql: str) -> str:
            # In another process: see _CLEAR_INSTALL_LOCK in sandbox.py.
            code = (
                "import sqlite3, sys\n"
                "c = sqlite3.connect(sys.argv[1], timeout=10)\n"
                "print(c.execute(sys.argv[2]).fetchall()); c.commit()"
            )
            return subprocess.run(
                [sys.executable, "-c", code, str(db), sql],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()

        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            # Interrupting the SDK itself leaves the lock in about 1 of 20 tries.
            rng = random.Random(7)
            for _ in range(200):
                t = asyncio.create_task(_list_all_sandboxes(15.0))
                await asyncio.sleep(rng.uniform(0, 0.02))
                t.cancel()
                await asyncio.wait({t})
            await _wait_until(lambda: not _sdk_calls)
            # A released lock keeps its row, without a holder.
            held = (
                "SELECT holder_pid FROM maintenance_lease"
                " WHERE name='install_exclusive' AND holder_pid IS NOT NULL"
            )
            self.assertEqual(query(held), "[]")
        finally:
            await mgr.close()

        # A server that was killed at the wrong moment left the lock.
        query(
            "INSERT OR REPLACE INTO maintenance_lease"
            " (name, holder_pid, lease_expires_at)"
            " VALUES ('install_exclusive', 7, '2999-01-01 00:00:00.0')"
        )
        with self.assertRaisesRegex(Exception, "install operation in progress"):
            await Sandbox.get(self._sid("lock"))
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            self.assertEqual((await mgr.run(self._sid("lock"), "echo ok")).exit_code, 0)
        finally:
            await mgr.close()

    async def test_16_reaper_survives_an_error(self) -> None:
        cfg = replace(self.base_cfg, reap_interval_seconds=0.05)
        mgr = SandboxManager(cfg)
        calls = 0

        async def broken() -> None:
            nonlocal calls
            calls += 1
            raise OSError("disk trouble")

        mgr._idle_once = broken  # type: ignore[method-assign]
        await mgr.start()
        try:
            await _wait_until(lambda: calls >= 3, timeout=5.0)
        finally:
            await mgr.close()

    async def test_17_real_server_clients_come_and_go_then_sigterm(self) -> None:
        port = _free_port()
        url = f"http://127.0.0.1:{port}/mcp"
        sid = self._sid("serve")

        proc = await self._start_server(port)
        try:
            async with (
                streamable_http_client(url) as (r1, w1, _),
                ClientSession(r1, w1) as first,
            ):
                await first.initialize()
                busy = asyncio.create_task(
                    first.call_tool(
                        "run", {"session_id": sid, "command": "sleep 4; echo done"}
                    )
                )
                await _wait_until(lambda: _find_vm_pids(vm_name(sid)), timeout=15.0)
                async with (
                    streamable_http_client(url) as (r2, w2, _),
                    ClientSession(r2, w2) as second,
                ):
                    await second.initialize()
                result = await busy
                self.assertFalse(result.isError, result.content[0].text)
                self.assertIn("done", result.content[0].text)

                # Stop the server while a command runs and its client stays.
                stuck = asyncio.create_task(
                    first.call_tool(
                        "run",
                        {
                            "session_id": sid,
                            "command": "echo kept > /work/last; sleep 60",
                        },
                    )
                )
                await asyncio.sleep(1.0)
                began = time.monotonic()
                proc.terminate()
                await asyncio.wait_for(proc.wait(), timeout=8.0)
                self.assertLess(time.monotonic() - began, 8.0)
                self.assertEqual(_find_vm_pids(vm_name(sid)), [])
                stuck.cancel()
                await asyncio.wait({stuck})
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            r = await mgr.run(sid, "cat /work/last")
            self.assertEqual(r.stdout, "kept\n")
        finally:
            await mgr.close()

    async def test_18_sigterm_keeps_files_of_idle_vm(self) -> None:
        port = _free_port()
        sid = self._sid("idle-term")
        proc = await self._start_server(port)
        try:
            async with (
                streamable_http_client(f"http://127.0.0.1:{port}/mcp") as (r, w, _),
                ClientSession(r, w) as client,
            ):
                await client.initialize()
                result = await client.call_tool(
                    "run", {"session_id": sid, "command": "echo kept > /work/f"}
                )
                self.assertFalse(result.isError, result.content[0].text)
                proc.terminate()
                await asyncio.wait_for(proc.wait(), timeout=8.0)
            self.assertEqual(_find_vm_pids(vm_name(sid)), [])
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            self.assertEqual((await mgr.run(sid, "cat /work/f")).stdout, "kept\n")
        finally:
            await mgr.close()

    async def _running_vms(self) -> set[str]:
        boxes = await _list_all_sandboxes(15.0)
        return {b.name for b in boxes if await b.status() in ACTIVE_STATUSES}

    async def test_19_slow_create_is_tracked_after_cancel(self) -> None:
        real_create = Sandbox.create
        finished = asyncio.Event()

        async def slow_create(*args: Any, **kwargs: Any) -> Sandbox:
            await asyncio.sleep(11.0)  # longer than the whole cleanup
            try:
                return await real_create(*args, **kwargs)
            finally:
                finished.set()

        cfg = replace(self.base_cfg, reap_interval_seconds=0.2)
        creating = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "creating":
                creating.set()

        mgr = SandboxManager(cfg, on_phase=on_phase)
        await mgr.start()
        try:
            sid = self._sid("slow-create")
            name = vm_name(sid)
            with mock.patch.object(Sandbox, "create", slow_create):
                t = asyncio.create_task(mgr.run(sid, "echo never"))
                await asyncio.wait_for(creating.wait(), timeout=10.0)
                await asyncio.sleep(0)
                began = time.monotonic()
                t.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await t
                self.assertLess(time.monotonic() - began, 9.5)
                # The VM may still appear, so its slot is not free yet.
                self.assertIn(name, mgr._slot_holders)
                await asyncio.wait_for(finished.wait(), timeout=20.0)
            await _wait_until(lambda: name not in mgr._slot_holders, timeout=15.0)
            self.assertNotIn(name, await self._running_vms())
            self.assertEqual((await mgr.run(sid, "echo ok")).stdout, "ok\n")
        finally:
            await mgr.close()

    async def test_20_failed_stop_keeps_slot_and_is_retried(self) -> None:
        async def broken(*_args: Any, **_kwargs: Any) -> None:
            raise RuntimeError("no luck")

        cfg = replace(self.base_cfg, max_vms=1, slot_wait_seconds=0.5)
        mgr = SandboxManager(cfg)
        await mgr.start()
        try:
            sid, name = self._sid("stuck"), vm_name(self._sid("stuck"))
            await mgr.run(sid, "echo kept > /work/f")
            with (
                mock.patch.object(Sandbox, "stop", broken),
                mock.patch.object(Sandbox, "kill", broken),
            ):
                with self.assertRaisesRegex(ExecTimeoutError, "still being stopped"):
                    await mgr.run(sid, "sleep 60", timeout_seconds=1)
                self.assertIn(name, await self._running_vms())
                self.assertEqual(mgr._slot_holders, {name})
                with self.assertRaisesRegex(WorkspaceError, "was not run"):
                    await mgr.run(sid, "touch /work/overlap")
                with self.assertRaises(NoFreeSlotError):
                    await mgr.run(self._sid("other"), "echo no")
            await mgr._idle_once()
            self.assertEqual(mgr._slot_holders, set())
            self.assertNotIn(name, await self._running_vms())
            self.assertEqual((await mgr.run(sid, "ls /work")).stdout, "f\n")
        finally:
            await mgr.close()

    async def test_21_late_remove_cannot_delete_newer_files(self) -> None:
        real_remove = Sandbox.remove
        entered = asyncio.Event()

        async def slow_remove(*args: Any, **kwargs: Any) -> None:
            entered.set()
            await asyncio.sleep(3.0)
            await real_remove(*args, **kwargs)

        # Only this test calls the reaper's steps.
        mgr = SandboxManager(replace(self.base_cfg, reap_interval_seconds=3600.0))
        await mgr.start()
        try:
            sid = self._sid("late-remove")
            name = vm_name(sid)
            await mgr.run(sid, "echo old > /work/old")
            mgr._sessions[name].last_used = -1e9
            await mgr._idle_once()
            os.utime(mgr._activity_dir / name, (1, 1))
            mgr.config = replace(mgr.config, sdk_timeout_seconds=2.0)
            with mock.patch.object(Sandbox, "remove", slow_remove):
                await mgr._expire_once()  # gives up after 2 s; the remove goes on
                self.assertTrue(entered.is_set())
                r = await mgr.run(sid, "echo new > /work/new")
            self.assertTrue(r.vm_is_new)
            await _wait_until(lambda: not _sdk_calls)
            self.assertEqual((await mgr.run(sid, "ls /work")).stdout, "new\n")
        finally:
            await mgr.close()

    async def test_22_call_during_expiry_check_keeps_files(self) -> None:
        # Only this test calls the reaper's steps.
        mgr = SandboxManager(replace(self.base_cfg, reap_interval_seconds=3600.0))
        await mgr.start()
        real_status = Sandbox.status
        calls: list[asyncio.Task[Any]] = []
        try:
            sid = self._sid("expiry-race")
            name = vm_name(sid)
            await mgr.run(sid, "echo kept > /work/f")
            mgr._sessions[name].last_used = -1e9
            await mgr._idle_once()
            os.utime(mgr._activity_dir / name, (1, 1))

            async def status(box: Sandbox) -> Any:
                if box.name == name and not calls:
                    calls.append(asyncio.create_task(mgr.run(sid, "cat /work/f")))
                    await asyncio.sleep(0.1)
                return await real_status(box)

            with mock.patch.object(Sandbox, "status", status):
                await mgr._expire_once()
                self.assertEqual((await calls[0]).stdout, "kept\n")
        finally:
            await mgr.close()

    async def test_23_errors_free_the_slot_and_closed_manager_refuses(self) -> None:
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        try:
            with mock.patch.object(Sandbox, "create", side_effect=ValueError("odd")):
                with self.assertRaises(VmCrashedError):
                    await mgr.run(self._sid("odd"), "echo no")
            self.assertEqual(mgr._slot_holders, set())
        finally:
            await mgr.close()
        with self.assertRaisesRegex(WorkspaceError, "shutting down"):
            await mgr.run(self._sid("closed"), "echo no")

    @staticmethod
    def _rss_mib() -> float:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024.0
        return 0.0

    def _make_files_dir(self) -> Path:
        root = Path(self.base_cfg.msb_home) / f"test-files-{uuid.uuid4().hex[:8]}"
        root.mkdir(parents=True, exist_ok=True)
        self.addCleanup(lambda: shutil.rmtree(root, ignore_errors=True))
        return root

    @contextlib.asynccontextmanager
    async def _run_app(
        self,
        *,
        cfg: SandboxConfig | None = None,
        token: str = "mcp-secret",
        files_token: str = "files-secret",
        file_store_config: FileStoreConfig | None = None,
        on_phase: Any = None,
    ) -> Any:
        port = _free_port()
        use_cfg = cfg if cfg is not None else self.base_cfg
        mgr = SandboxManager(use_cfg, on_phase=on_phase)
        fcfg = (
            file_store_config
            if file_store_config is not None
            else FileStoreConfig(root_dir=self._make_files_dir())
        )
        store = FileStore(fcfg) if files_token else None
        app, _ = create_app(
            use_cfg,
            host="127.0.0.1",
            port=port,
            token=token,
            files_token=files_token,
            manager=mgr,
            file_store_config=fcfg,
            file_store=store,
        )
        server = uvicorn.Server(
            uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        )
        srv_task = asyncio.create_task(server.serve())
        await _wait_until(lambda: server.started, timeout=10.0)
        try:
            yield port, mgr, store
        finally:
            server.should_exit = True
            await srv_task

    async def test_24_file_roundtrip_0b_1b_100mb_and_import_paths(self) -> None:
        sid = self._sid("roundtrip")
        mcp_tok = "mcp-tok-24"
        files_tok = "files-tok-24"
        fcfg = FileStoreConfig(
            root_dir=self._make_files_dir(),
            max_bytes=100 * 1024 * 1024,
            total_bytes=300 * 1024 * 1024,
        )
        async with self._run_app(
            token=mcp_tok, files_token=files_tok, file_store_config=fcfg
        ) as (port, _mgr, _store):
            base = f"http://127.0.0.1:{port}"
            mcp_h = {"Authorization": f"Bearer {mcp_tok}"}
            files_h = {"Authorization": f"Bearer {files_tok}"}

            async with (
                httpx.AsyncClient(headers=mcp_h, timeout=180.0) as hc_mcp,
                httpx.AsyncClient(headers=files_h, timeout=180.0) as hc_files,
                streamable_http_client(f"{base}/mcp", http_client=hc_mcp) as (r, w, _),
                ClientSession(r, w) as client,
            ):
                await client.initialize()
                tools = (await client.list_tools()).tools
                self.assertEqual(
                    [t.name for t in tools], ["run", "view", "import", "export"]
                )
                run_desc = tools[0].description or ""
                self.assertIn("view", run_desc)
                self.assertIn("export", run_desc)

                # 0-byte and 1-byte round trips
                for label, payload in (("empty.bin", b""), ("one.bin", b"Z")):
                    up = await hc_files.post(
                        f"{base}/files", params={"name": label}, content=payload
                    )
                    self.assertEqual(up.status_code, 201, up.text)
                    meta = up.json()
                    self.assertEqual(meta["name"], label)
                    self.assertEqual(meta["size"], len(payload))
                    self.assertTrue(meta["id"].startswith("file_"))
                    self.assertTrue(meta["expires_at"].endswith("Z"))

                    imp = await client.call_tool(
                        "import",
                        {
                            "session_id": sid,
                            "file_id": meta["id"],
                            "path": f"sub/{label}",
                        },
                    )
                    self.assertFalse(imp.isError, imp.content[0].text)
                    self.assertIn(f"/work/sub/{label}", imp.content[0].text)

                    exp = await client.call_tool(
                        "export",
                        {"session_id": sid, "path": f"sub/{label}"},
                    )
                    self.assertFalse(exp.isError, exp.content[0].text)
                    lines = exp.content[0].text.splitlines()
                    self.assertEqual(len(lines), 4)
                    self.assertEqual(lines[0], f"Exported /work/sub/{label}")
                    self.assertTrue(lines[1].startswith("file_id: file_"))
                    self.assertEqual(lines[2], f"name: {label}")
                    self.assertEqual(lines[3], f"size: {len(payload)} bytes")
                    exp_id = lines[1].split(": ", 1)[1]

                    dl = await hc_files.get(f"{base}/files/{exp_id}")
                    self.assertEqual(dl.status_code, 200)
                    self.assertEqual(dl.content, payload)
                    self.assertEqual(
                        dl.headers["content-type"], "application/octet-stream"
                    )
                    self.assertEqual(dl.headers["x-content-type-options"], "nosniff")
                    self.assertEqual(dl.headers["content-length"], str(len(payload)))
                    self.assertIn("attachment;", dl.headers["content-disposition"])

                # Path ending in '/', existing directory, replacing regular file, replay safety
                up_r = await hc_files.post(
                    f"{base}/files", params={"name": "data.txt"}, content=b"v1"
                )
                fid1 = up_r.json()["id"]
                imp_dir = await client.call_tool(
                    "import", {"session_id": sid, "file_id": fid1, "path": "dir1/"}
                )
                self.assertFalse(imp_dir.isError, imp_dir.content[0].text)
                self.assertIn("/work/dir1/data.txt", imp_dir.content[0].text)
                self.assertNotIn("replaced", imp_dir.content[0].text)

                # Import into existing directory without trailing slash -> replaces file
                up_r2 = await hc_files.post(
                    f"{base}/files", params={"name": "data.txt"}, content=b"v22"
                )
                fid2 = up_r2.json()["id"]
                imp_rep = await client.call_tool(
                    "import", {"session_id": sid, "file_id": fid2, "path": "dir1"}
                )
                self.assertFalse(imp_rep.isError, imp_rep.content[0].text)
                self.assertIn("replaced", imp_rep.content[0].text)

                # Replay with same weftline/call_id succeeds for import/export
                for _ in range(2):
                    req = CallToolRequest(
                        method="tools/call",
                        params=CallToolRequestParams(
                            name="export",
                            arguments={"session_id": sid, "path": "dir1/data.txt"},
                            _meta={"weftline/call_id": "replay-safe-id"},
                        ),
                    )
                    rep_res = await client.send_request(req, CallToolResult)
                    self.assertFalse(rep_res.isError, rep_res.content[0].text)

                # 100 MiB round trip with flat server Python RSS
                size_100m = 100 * 1024 * 1024
                block = os.urandom(1024 * 1024)
                expected_sha = hashlib.sha256()
                for i in range(100):
                    # Vary each 1 MiB block slightly so it's non-trivial data.
                    b_i = bytes([i]) + block[1:]
                    expected_sha.update(b_i)
                want_digest = expected_sha.hexdigest()

                async def gen_100m() -> Any:
                    for i in range(100):
                        yield bytes([i]) + block[1:]

                rss_before = self._rss_mib()
                up100 = await hc_files.post(
                    f"{base}/files",
                    params={"name": "big.bin"},
                    content=gen_100m(),
                    headers={"Content-Length": str(size_100m)},
                )
                self.assertEqual(up100.status_code, 201, up100.text)
                fid100 = up100.json()["id"]
                self.assertEqual(up100.json()["size"], size_100m)

                imp100 = await client.call_tool(
                    "import", {"session_id": sid, "file_id": fid100, "path": "big.bin"}
                )
                self.assertFalse(imp100.isError, imp100.content[0].text)

                exp100 = await client.call_tool(
                    "export", {"session_id": sid, "path": "big.bin"}
                )
                self.assertFalse(exp100.isError, exp100.content[0].text)
                exp100_id = exp100.content[0].text.splitlines()[1].split(": ", 1)[1]

                got_sha = hashlib.sha256()
                got_len = 0
                async with hc_files.stream("GET", f"{base}/files/{exp100_id}") as resp:
                    self.assertEqual(resp.status_code, 200)
                    async for chunk in resp.aiter_bytes(256 * 1024):
                        got_sha.update(chunk)
                        got_len += len(chunk)
                rss_after = self._rss_mib()
                self.assertEqual(got_len, size_100m)
                self.assertEqual(got_sha.hexdigest(), want_digest)
                # Server Python RSS should stay well below the 100 MiB file size.
                self.assertLess(rss_after - rss_before, 45.0)

    async def test_25_hostile_vm_files_do_not_break_vm(self) -> None:
        sid = self._sid("hostile")
        fcfg = FileStoreConfig(
            root_dir=self._make_files_dir(),
            max_bytes=512 * 1024,
            total_bytes=4 * 1024 * 1024,
        )
        store = FileStore(fcfg)
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        await store.start()
        try:
            # Prepare hostile files inside the VM
            setup_cmd = (
                "mkfifo /work/myfifo && "
                "mkdir -p /work/mydir && "
                "truncate -s 10G /work/sparse10g && "
                "ln -s /etc/shadow /work/shadow_link && "
                "echo ok > /work/marker"
            )
            r0 = await mgr.run(sid, setup_cmd)
            self.assertEqual(r0.exit_code, 0, r0.stderr)
            vm_pids_before = _find_vm_pids(vm_name(sid))
            self.assertTrue(vm_pids_before)

            cases = [
                ("/work/myfifo", "FIFO"),
                ("/dev/zero", "device"),
                ("/work/mydir", "directory"),
                ("/work/sparse10g", "too large"),
                ("/work/shadow_link", "Cannot open"),
                ("/work/does-not-exist", "Cannot open"),
            ]
            for path, expected_substr in cases:
                with self.assertRaises(HelperError) as cm:
                    await mgr.export_file(sid, path, store, timeout_seconds=10)
                self.assertIn(expected_substr, str(cm.exception))

            # Growing file past limit
            r_grow = await mgr.run(
                sid,
                "python3 -c 'import subprocess; "
                'subprocess.Popen(["sh", "-c", '
                '"while true; do head -c 65536 /dev/zero >> /work/grow; sleep 0.005; done"], '
                "stdout=-3, stderr=-3)' && sleep 0.05",
            )
            self.assertEqual(r_grow.exit_code, 0)
            # Wait briefly until it's growing or small, then export with small limit
            with self.assertRaises(HelperError):
                await mgr.export_file(
                    sid, "/work/grow", store, max_bytes=32 * 1024, timeout_seconds=10
                )

            # Unwritable target on import
            async with store.open_writer("test.txt") as w:
                await w.write(b"hello")
                meta = await w.commit()
            fh, _ = await store.open_read(meta.id)
            try:
                with self.assertRaises(HelperError):
                    await mgr.import_file(sid, fh, meta.name, meta.size, "/etc/nope")
            finally:
                fh.close()

            # Same VM process is still alive and usable!
            self.assertEqual(_find_vm_pids(vm_name(sid)), vm_pids_before)
            r_after = await mgr.run(sid, "cat /work/marker")
            self.assertEqual(r_after.exit_code, 0)
            self.assertEqual(r_after.stdout.strip(), "ok")
        finally:
            await store.close()
            await mgr.close()

    async def test_26_cancel_timeout_disk_full_aborted_sigkill_and_quota(self) -> None:
        # 1. Cancel and timeout during import, export, view
        running_ev = asyncio.Event()

        async def on_phase(phase: str) -> None:
            if phase == "running_exec":
                running_ev.set()

        cfg = replace(self.base_cfg, disk_mib=256)
        fcfg = FileStoreConfig(
            root_dir=self._make_files_dir(),
            max_bytes=50 * 1024 * 1024,
            total_bytes=100 * 1024 * 1024,
        )
        store = FileStore(fcfg)
        mgr = SandboxManager(cfg, on_phase=on_phase)
        await mgr.start()
        await store.start()
        try:
            sid = self._sid("cancel-ops")
            # Prepare a 40 MiB file for export cancel & a file for import cancel
            r_mk = await mgr.run(
                sid, "dd if=/dev/zero of=/work/big40 bs=1M count=40 2>/dev/null"
            )
            self.assertEqual(r_mk.exit_code, 0)

            # Cancel during export
            running_ev.clear()
            t_exp = asyncio.create_task(mgr.export_file(sid, "/work/big40", store))
            await asyncio.wait_for(running_ev.wait(), timeout=15.0)
            t_exp.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t_exp
            self.assertEqual(len(mgr._slot_holders), 0)
            self.assertEqual(store._reserved_bytes, 0)
            self.assertEqual(store._used_bytes, 0)

            # Cancel during import
            async with store.open_writer("in.bin") as w:
                await w.write(b"x" * (10 * 1024 * 1024))
                meta_in = await w.commit()
            fh, _ = await store.open_read(meta_in.id)
            try:
                running_ev.clear()
                t_imp = asyncio.create_task(
                    mgr.import_file(sid, fh, meta_in.name, meta_in.size, "dest.bin")
                )
                await asyncio.wait_for(running_ev.wait(), timeout=15.0)
                t_imp.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await t_imp
            finally:
                fh.close()
            self.assertEqual(len(mgr._slot_holders), 0)

            # Timeout during import (helper stops reading stdin), export, and view
            with mock.patch("sandbox._GUEST_HELPER", "import time; time.sleep(30)"):
                fh_hang, _ = await store.open_read(meta_in.id)
                try:
                    with self.assertRaises(ExecTimeoutError):
                        await mgr.import_file(
                            sid,
                            fh_hang,
                            meta_in.name,
                            meta_in.size,
                            "hang.bin",
                            timeout_seconds=1,
                        )
                finally:
                    fh_hang.close()
                self.assertEqual(len(mgr._slot_holders), 0)

                with self.assertRaises(ExecTimeoutError):
                    await mgr.export_file(sid, "/work/big40", store, timeout_seconds=1)
                self.assertEqual(len(mgr._slot_holders), 0)
                self.assertEqual(store._reserved_bytes, 0)

                with self.assertRaises(ExecTimeoutError):
                    await mgr.view_image(sid, "/work/big40", timeout_seconds=1)
                self.assertEqual(len(mgr._slot_holders), 0)

            # Cancel during view (large enough PNG or right at running_exec)
            r_img = await mgr.run(
                sid,
                "python3 -c 'from PIL import Image; "
                'Image.new("RGB", (2000, 2000), (1, 2, 3)).save("/work/big.png")\'',
            )
            self.assertEqual(r_img.exit_code, 0, r_img.stderr)
            running_ev.clear()
            t_view = asyncio.create_task(mgr.view_image(sid, "/work/big.png"))
            await asyncio.wait_for(running_ev.wait(), timeout=15.0)
            t_view.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t_view
            self.assertEqual(len(mgr._slot_holders), 0)

            # Full VM disk during import leaves no partial target and no temp file
            r_fill = await mgr.run(
                sid,
                "rm -f /work/big40 /work/dest.bin /work/big.png; "
                "dd if=/dev/zero of=/work/filler bs=1M count=250 2>/dev/null; true",
                timeout_seconds=20,
            )
            self.assertEqual(r_fill.exit_code, 0)
            fh2, _ = await store.open_read(meta_in.id)
            try:
                with self.assertRaises(HelperError):
                    await mgr.import_file(
                        sid, fh2, meta_in.name, meta_in.size, "nospace.bin"
                    )
            finally:
                fh2.close()
            r_ls = await mgr.run(sid, "ls -la /work")
            self.assertNotIn("nospace.bin", r_ls.stdout)
            self.assertNotIn(".ws-import-", r_ls.stdout)
            await mgr.run(sid, "rm -f /work/filler")
        finally:
            await store.close()
            await mgr.close()

        # 2. Aborted upload, stalled upload, parallel uploads over total, 413, 507
        q_dir = self._make_files_dir()
        q_cfg = FileStoreConfig(
            root_dir=q_dir,
            max_bytes=800,
            total_bytes=1024,
            stall_timeout_seconds=0.4,
        )
        async with self._run_app(
            token="mcp-26", files_token="files-26", file_store_config=q_cfg
        ) as (port, _mgr, q_store):
            base = f"http://127.0.0.1:{port}"
            fhdr = {"Authorization": "Bearer files-26"}
            assert q_store is not None

            async with httpx.AsyncClient(headers=fhdr, timeout=10.0) as hc:
                # Too large -> 413
                r413 = await hc.post(f"{base}/files?name=big", content=b"x" * 900)
                self.assertEqual(r413.status_code, 413)
                self.assertIn("error", r413.json())

                # Stalled upload -> 408 and nothing left
                async def stalling_body() -> Any:
                    yield b"part1"
                    await asyncio.sleep(1.0)
                    yield b"part2"

                r408 = await hc.post(
                    f"{base}/files?name=stall", content=stalling_body()
                )
                self.assertEqual(r408.status_code, 408)
                self.assertEqual(q_store._reserved_bytes, 0)
                self.assertEqual(q_store._used_bytes, 0)
                self.assertEqual(list((q_dir / ".tmp").iterdir()), [])

                # Aborted upload (raw socket closes halfway)
                sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
                sock.sendall(
                    b"POST /files?name=abort HTTP/1.1\r\n"
                    b"Host: 127.0.0.1\r\n"
                    b"Authorization: Bearer files-26\r\n"
                    b"Content-Length: 500\r\n\r\n"
                    b"partial-data"
                )
                await asyncio.sleep(0.1)
                sock.close()
                await _wait_until(
                    lambda: q_store._reserved_bytes == 0
                    and len(list((q_dir / ".tmp").iterdir())) == 0,
                    timeout=5.0,
                )
                self.assertEqual(q_store._used_bytes, 0)

                # Parallel uploads with Content-Length over total_bytes (700 + 700 > 1024):
                # upfront reservation guarantees exactly one 201 and one 507.
                gate = asyncio.Event()

                async def slow_700() -> Any:
                    yield b"a" * 400
                    await gate.wait()
                    yield b"b" * 300

                cl_hdr = {"Content-Length": "700"}
                t1 = asyncio.create_task(
                    hc.post(f"{base}/files?name=p1", content=slow_700(), headers=cl_hdr)
                )
                t2 = asyncio.create_task(
                    hc.post(f"{base}/files?name=p2", content=slow_700(), headers=cl_hdr)
                )
                await asyncio.sleep(0.15)
                gate.set()
                res1, res2 = await asyncio.gather(t1, t2)
                statuses = sorted([res1.status_code, res2.status_code])
                self.assertEqual(statuses, [201, 507])
                self.assertEqual(q_store._reserved_bytes, 0)
                self.assertEqual(q_store._used_bytes, 700)

                # Parallel chunked uploads (no Content-Length) also cannot exceed total_bytes.
                c1 = asyncio.create_task(
                    hc.post(f"{base}/files?name=c1", content=slow_700())
                )
                c2 = asyncio.create_task(
                    hc.post(f"{base}/files?name=c2", content=slow_700())
                )
                cr1, cr2 = await asyncio.gather(c1, c2)
                self.assertEqual(sorted([cr1.status_code, cr2.status_code]), [507, 507])
                self.assertEqual(q_store._reserved_bytes, 0)
                self.assertEqual(q_store._used_bytes, 700)

                # Another 400-byte upload gets 507 and does NOT delete the earlier file!
                r_full = await hc.post(f"{base}/files?name=p3", content=b"c" * 400)
                self.assertEqual(r_full.status_code, 507)
                winner = (
                    res1.json()["id"] if res1.status_code == 201 else res2.json()["id"]
                )
                dl_w = await hc.get(f"{base}/files/{winner}")
                self.assertEqual(dl_w.status_code, 200)
                self.assertEqual(len(dl_w.content), 700)

        # 3. Server SIGKILL during upload leaves no partial file after restart
        kill_port = _free_port()
        # Run server in a subprocess using its own MSB_HOME so it doesn't touch ours
        sub_home = Path(self.base_cfg.msb_home) / f"sigkill-sub-{uuid.uuid4().hex[:8]}"
        sub_home.mkdir(parents=True, exist_ok=True)
        self.addCleanup(lambda: shutil.rmtree(sub_home, ignore_errors=True))
        script = (
            "import asyncio, uvicorn\n"
            "from pathlib import Path\n"
            "from files import FileStore, FileStoreConfig\n"
            "from server import create_app\n"
            "from sandbox import SandboxConfig\n"
            f"cfg = SandboxConfig.from_env()\n"
            f"fcfg = FileStoreConfig(root_dir=Path({str(sub_home / 'files')!r}))\n"
            "app, _ = create_app(cfg, host='127.0.0.1', port="
            f"{kill_port}, files_token='kill-tok', file_store_config=fcfg)\n"
            f"uvicorn.run(app, host='127.0.0.1', port={kill_port}, log_level='error')\n"
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", script, stderr=asyncio.subprocess.DEVNULL
        )
        try:
            await _wait_until(
                lambda: socket.socket().connect_ex(("127.0.0.1", kill_port)) == 0,
                timeout=20.0,
            )
            sock = socket.create_connection(("127.0.0.1", kill_port), timeout=5.0)
            sock.sendall(
                b"POST /files?name=killed.bin HTTP/1.1\r\n"
                b"Host: 127.0.0.1\r\n"
                b"Authorization: Bearer kill-tok\r\n"
                b"Content-Length: 1048576\r\n\r\n" + b"X" * 65536
            )
            await _wait_until(
                lambda: (sub_home / "files" / ".tmp").exists()
                and len(list((sub_home / "files" / ".tmp").iterdir())) > 0,
                timeout=5.0,
            )
            os.kill(proc.pid, signal.SIGKILL)
            await proc.wait()
            sock.close()
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

        recovered = FileStore(FileStoreConfig(root_dir=sub_home / "files"))
        await recovered.start()
        try:
            self.assertEqual(len(recovered._files), 0)
            self.assertEqual(recovered._used_bytes, 0)
            self.assertEqual(list((sub_home / "files" / ".tmp").iterdir()), [])
        finally:
            await recovered.close()

    async def test_27_imported_file_survives_immediate_vm_sigkill(self) -> None:
        sid = self._sid("durable")
        name = vm_name(sid)
        store = FileStore(FileStoreConfig(root_dir=self._make_files_dir()))
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        await store.start()
        try:
            payload = os.urandom(2 * 1024 * 1024)
            want_sha = hashlib.sha256(payload).hexdigest()
            async with store.open_writer("durable.bin") as w:
                await w.write(payload)
                meta = await w.commit()

            fh, _ = await store.open_read(meta.id)
            try:
                res = await mgr.import_file(
                    sid, fh, meta.name, meta.size, "durable.bin"
                )
                self.assertEqual(res.size, len(payload))
            finally:
                fh.close()

            # Immediately SIGKILL the VM with no sleep and no graceful stop!
            pids = _find_vm_pids(name)
            self.assertTrue(pids)
            for pid in pids:
                os.kill(pid, signal.SIGKILL)

            async def vm_dead() -> bool:
                sb = await Sandbox.get(name)
                return await sb.status() != SandboxStatus.RUNNING

            await _wait_until(vm_dead, timeout=5.0)

            r = await mgr.run(sid, "sha256sum /work/durable.bin")
            self.assertEqual(r.exit_code, 0, r.stderr)
            self.assertEqual(r.stdout.split()[0], want_sha)
        finally:
            await store.close()
            await mgr.close()

    async def test_28_tokens_404_expiry_and_hostile_names(self) -> None:
        # Equal tokens refused at startup
        bad_env = {
            **os.environ,
            "WORKSPACE_TOKEN": "same-secret",
            "WORKSPACE_FILES_TOKEN": "same-secret",
        }
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "/app/server.py",
            env=bad_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("WORKSPACE_FILES_TOKEN", err.decode(errors="replace"))

        # Token separation, 404 consistency, expiry, and hostile names
        exp_dir = self._make_files_dir()
        fcfg = FileStoreConfig(
            root_dir=exp_dir,
            expire_seconds=0.4,
            reap_interval_seconds=0.1,
        )
        async with self._run_app(
            token="mcp-only-tok",
            files_token="files-only-tok",
            file_store_config=fcfg,
        ) as (port, _mgr, store):
            base = f"http://127.0.0.1:{port}"
            assert store is not None
            async with httpx.AsyncClient(timeout=10.0) as hc:
                # Wrong token on /files and /mcp
                self.assertEqual(
                    (
                        await hc.post(
                            f"{base}/files?name=a",
                            headers={"Authorization": "Bearer mcp-only-tok"},
                            content=b"hi",
                        )
                    ).status_code,
                    401,
                )
                self.assertEqual(
                    (
                        await hc.post(
                            f"{base}/mcp",
                            headers={"Authorization": "Bearer files-only-tok"},
                            json={},
                        )
                    ).status_code,
                    401,
                )

                fhdr = {"Authorization": "Bearer files-only-tok"}
                # Upload and let it expire
                up = await hc.post(
                    f"{base}/files?name=temp.txt", headers=fhdr, content=b"bye"
                )
                self.assertEqual(up.status_code, 201)
                exp_id = up.json()["id"]
                await asyncio.sleep(0.55)

                # Guessed, malformed, and expired IDs all produce the exact same 404 JSON
                guessed = await hc.get(f"{base}/files/file_" + "a" * 26, headers=fhdr)
                malformed1 = await hc.get(f"{base}/files/not-an-id", headers=fhdr)
                malformed2 = await hc.get(f"{base}/files/file_UPPERCASE", headers=fhdr)
                expired = await hc.get(f"{base}/files/{exp_id}", headers=fhdr)
                for resp in (guessed, malformed1, malformed2, expired):
                    self.assertEqual(resp.status_code, 404)
                    self.assertEqual(resp.json(), {"error": "File not found."})

                # Periodic reaper deletes the expired file from disk
                await _wait_until(
                    lambda: not (exp_dir / f"{exp_id}.bin").exists()
                    and not (exp_dir / f"{exp_id}.json").exists(),
                    timeout=5.0,
                )

                # Hostile names
                hostile_names = [
                    "../../x",
                    "foo\r\nX-Injected: 1\nbar",
                    'a"b\\c.txt',
                    "報表.csv",
                    "a" * 5000 + ".txt",
                    "",
                    "..",
                ]
                for raw_name in hostile_names:
                    up_h = await hc.post(
                        f"{base}/files",
                        params={"name": raw_name},
                        headers=fhdr,
                        content=b"ok",
                    )
                    self.assertEqual(up_h.status_code, 201, raw_name)
                    m = up_h.json()
                    self.assertNotIn("\n", m["name"])
                    self.assertNotIn("\r", m["name"])
                    self.assertNotIn("/", m["name"])
                    self.assertLessEqual(len(m["name"].encode("utf-8")), 200)
                    dl_h = await hc.get(f"{base}/files/{m['id']}", headers=fhdr)
                    self.assertEqual(dl_h.status_code, 200)
                    cd = dl_h.headers["content-disposition"]
                    self.assertTrue(cd.startswith("attachment;"))
                    self.assertNotIn("\n", cd)
                    self.assertNotIn("\r", cd)
                    self.assertNotIn("x-injected", {k.lower() for k in dl_h.headers})
                    if raw_name == "報表.csv":
                        self.assertIn("filename*=UTF-8''%E5%A0%B1%E8%A1%A8.csv", cd)

    async def test_29_view_images_and_bad_inputs(self) -> None:
        sid = self._sid("view-img")
        async with self._run_app(token="mcp-29", files_token="") as (
            port,
            _mgr,
            _store,
        ):
            base = f"http://127.0.0.1:{port}"
            headers = {"Authorization": "Bearer mcp-29"}
            async with (
                httpx.AsyncClient(headers=headers, timeout=60.0) as hc,
                streamable_http_client(f"{base}/mcp", http_client=hc) as (r, w, _),
                ClientSession(r, w) as client,
            ):
                await client.initialize()
                # Generate all test images inside the VM with Pillow
                gen_cmd = r"""python3 - <<'PY'
import os
from PIL import Image

# 1. Large noisy PNG (2400x1800 -> resized to 1568x1176, PNG > 1 MiB -> JPEG)
raw = os.urandom(2400 * 1800 * 3)
Image.frombytes("RGB", (2400, 1800), raw).save("/work/large.png")

# 2. Small transparent RGBA PNG -> stays PNG
rgba = Image.new("RGBA", (120, 80), (255, 0, 0, 128))
rgba.save("/work/trans.png")

# 3. JPEG with EXIF Orientation=6 (90 CW): 200x100 raw -> 100x200 after transpose
im_exif = Image.new("RGB", (200, 100), (10, 20, 30))
exif = im_exif.getexif()
exif[274] = 6
im_exif.save("/work/exif.jpg", format="JPEG", exif=exif)

# 4. WebP
Image.new("RGB", (150, 90), (0, 255, 0)).save("/work/pic.webp", format="WEBP")

# 5. Animated GIF (2 frames: frame 0 red, frame 1 blue)
f0 = Image.new("RGB", (60, 60), (255, 0, 0))
f1 = Image.new("RGB", (60, 60), (0, 0, 255))
f0.save("/work/anim.gif", save_all=True, append_images=[f1], duration=100, loop=0)

# 6. Text file renamed to .png
open("/work/fake.png", "w").write("not really a png")

# 7. Decompression bomb (10000x10000 = 100M pixels, compresses tiny as solid color)
Image.MAX_IMAGE_PIXELS = None
Image.new("1", (10000, 10000), 0).save("/work/bomb.png")

# 8. Truncated PNG
data = open("/work/large.png", "rb").read()
open("/work/trunc.png", "wb").write(data[:2000])
PY"""
                r_gen = await client.call_tool(
                    "run", {"session_id": sid, "command": gen_cmd}
                )
                self.assertFalse(r_gen.isError, r_gen.content[0].text)
                self.assertIn("exit_code: 0", r_gen.content[0].text)
                vm_pids_before = _find_vm_pids(vm_name(sid))

                # 1. Large PNG -> resized to 1568x1176, JPEG
                v_large = await client.call_tool(
                    "view", {"session_id": sid, "path": "large.png"}
                )
                self.assertFalse(v_large.isError, v_large.content[0].text)
                self.assertEqual(len(v_large.content), 2)
                self.assertIn("original 2400x1800", v_large.content[0].text)
                self.assertIn("sent 1568x1176", v_large.content[0].text)
                self.assertEqual(v_large.content[1].mimeType, "image/jpeg")
                raw_large = base64.b64decode(v_large.content[1].data)
                self.assertTrue(raw_large.startswith(b"\xff\xd8\xff"))
                self.assertLessEqual(len(raw_large), 5 * 1024 * 1024)

                # 2. Transparent PNG -> PNG
                v_trans = await client.call_tool(
                    "view", {"session_id": sid, "path": "trans.png"}
                )
                self.assertFalse(v_trans.isError, v_trans.content[0].text)
                self.assertEqual(v_trans.content[1].mimeType, "image/png")
                self.assertTrue(
                    base64.b64decode(v_trans.content[1].data).startswith(
                        b"\x89PNG\r\n\x1a\n"
                    )
                )

                # 3. EXIF rotated JPEG -> 100x200
                v_exif = await client.call_tool(
                    "view", {"session_id": sid, "path": "exif.jpg"}
                )
                self.assertFalse(v_exif.isError, v_exif.content[0].text)
                self.assertIn("original 100x200", v_exif.content[0].text)

                # 4. WebP -> re-encoded PNG
                v_webp = await client.call_tool(
                    "view", {"session_id": sid, "path": "pic.webp"}
                )
                self.assertFalse(v_webp.isError, v_webp.content[0].text)
                self.assertEqual(v_webp.content[1].mimeType, "image/png")

                # 5. Animated GIF -> first frame only (PNG)
                v_gif = await client.call_tool(
                    "view", {"session_id": sid, "path": "anim.gif"}
                )
                self.assertFalse(v_gif.isError, v_gif.content[0].text)
                self.assertIn("original 60x60", v_gif.content[0].text)
                self.assertEqual(v_gif.content[1].mimeType, "image/png")

                # 6, 7, 8: text file, decompression bomb, truncated file -> readable errors
                for bad in ("fake.png", "bomb.png", "trunc.png"):
                    v_bad = await client.call_tool(
                        "view", {"session_id": sid, "path": bad}
                    )
                    self.assertTrue(v_bad.isError, f"{bad} should have failed")
                    self.assertEqual(len(v_bad.content), 1)

                # VM stayed running throughout all errors
                self.assertEqual(_find_vm_pids(vm_name(sid)), vm_pids_before)
                r_ok = await client.call_tool(
                    "run", {"session_id": sid, "command": "echo still-alive"}
                )
                self.assertFalse(r_ok.isError)
                self.assertIn("still-alive", r_ok.content[0].text)

    async def test_30_export_of_a_helper_killed_halfway_is_not_complete(self) -> None:
        store = FileStore(FileStoreConfig(root_dir=self._make_files_dir()))
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        await store.start()
        try:
            sid = self._sid("export-killed")
            # Waits for the helper, lets it send a part, then ends it.
            killer = (
                "import os, signal, time\n"
                "while True:\n"
                "    for pid in filter(str.isdigit, os.listdir('/proc')):\n"
                "        try:\n"
                "            cmd = open(f'/proc/{pid}/cmdline', 'rb').read()\n"
                "        except OSError:\n"
                "            continue\n"
                "        if b'\\0export\\0' in cmd:\n"
                "            time.sleep(0.15)\n"
                "            os.kill(int(pid), signal.SIGKILL)\n"
                "            raise SystemExit\n"
                "    time.sleep(0.005)\n"
            )
            await mgr.run(sid, f"cat > k.py <<'E'\n{killer}E\ntruncate -s 90M big")
            await mgr.run(sid, "nohup python3 k.py >/dev/null 2>&1 &")
            with self.assertRaises(HelperError):
                await mgr.export_file(sid, "big", store)
            self.assertEqual((store._files, store._reserved_bytes), ({}, 0))
            again = await mgr.export_file(sid, "big", store)
            self.assertEqual(again.size, 90 * 1024 * 1024)
            self.assertFalse(again.vm_is_new)
        finally:
            await mgr.close()
            await store.close()

    async def test_31_full_server_disk_and_cancelled_commit(self) -> None:
        store = FileStore(FileStoreConfig(root_dir=self._make_files_dir()))
        await store.start()
        full = OSError(errno.ENOSPC, "No space left on device")

        def left() -> Any:
            names = [p.name for p in store._root.rglob("*") if p.is_file()]
            return store._files, store._used_bytes, store._reserved_bytes, names

        try:
            # The disk is full while writing, or only at the end.
            with self.assertRaises(StorageFullError):
                async with store.open_writer("a") as w:
                    with mock.patch.object(w, "_fh", mock.Mock(write=_raises(full))):
                        await w.write(b"x" * 10)
            with mock.patch("files.os.fsync", _raises(full)):
                with self.assertRaises(StorageFullError):
                    async with store.open_writer("b") as w:
                        await w.write(b"x" * 10)
                        await w.commit()
            self.assertEqual(left(), ({}, 0, 0, []))

            # Cancelled during the commit, which then works or fails.
            finalize = store._finalize_sync
            for fails in (False, True):

                def slow(*args: Any) -> None:
                    time.sleep(0.3)
                    if fails:
                        raise full
                    finalize(*args)

                async def upload() -> None:
                    async with store.open_writer("c") as w:
                        await w.write(b"x" * 10)
                        await w.commit()

                with mock.patch.object(store, "_finalize_sync", slow):
                    task = asyncio.create_task(upload())
                    await asyncio.sleep(0.15)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                self.assertEqual(left(), ({}, 0, 0, []), f"commit fails: {fails}")
        finally:
            await store.close()

    async def test_32_transfers_that_something_else_disturbs(self) -> None:
        store = FileStore(FileStoreConfig(root_dir=self._make_files_dir()))
        mgr = SandboxManager(self.base_cfg)
        await mgr.start()
        await store.start()
        try:
            sid = self._sid("disturbed")
            # Waits for the helper named by argv[1], then does argv[2].
            watcher = (
                "import os, signal, sys, time\n"
                "word = b'\\0' + sys.argv[1].encode() + b'\\0'\n"
                "while True:\n"
                "    for pid in filter(str.isdigit, os.listdir('/proc')):\n"
                "        if int(pid) == os.getpid(): continue\n"
                "        try:\n"
                "            cmd = open(f'/proc/{pid}/cmdline', 'rb').read()\n"
                "        except OSError:\n"
                "            continue\n"
                "        if b'-I\\0' in cmd and word in cmd:\n"
                "            time.sleep(0.15)\n"
                "            if sys.argv[2] == 'kill': os.kill(int(pid), signal.SIGKILL)\n"
                "            else: os.truncate('big', 0)\n"
                "            raise SystemExit\n"
                "    time.sleep(0.005)\n"
            )
            await mgr.run(sid, f"cat > w.py <<'E'\n{watcher}E\ntruncate -s 90M big")

            # The file gets shorter while it is read.
            await mgr.run(sid, "nohup python3 w.py export cut >/dev/null 2>&1 &")
            with self.assertRaisesRegex(HelperError, "changed while it was read"):
                await mgr.export_file(sid, "big", store)
            self.assertEqual((store._files, store._reserved_bytes), ({}, 0))

            # The import is killed: the next one removes what it left.
            source = self._make_files_dir() / "source"
            source.parent.mkdir(parents=True, exist_ok=True)
            with open(source, "wb") as fh:
                fh.truncate(90 * 1024 * 1024)
            await mgr.run(sid, "nohup python3 w.py import kill >/dev/null 2>&1 &")
            with open(source, "rb") as fh, self.assertRaises(HelperError):
                await mgr.import_file(sid, fh, "a", 90 * 1024 * 1024, "in/a")
            res = await mgr.run(sid, "ls -A in")
            self.assertIn(".ws-import-", res.stdout)
            await mgr.import_file(sid, io.BytesIO(b"x"), "a", 1, "in/a")
            res = await mgr.run(sid, "ls -A in")
            self.assertEqual(res.stdout.strip(), "a")

            # The server's disk is full before the first byte: the VM stays up.
            full = OSError(errno.ENOSPC, "No space left on device")
            with mock.patch("files.tempfile.mkstemp", _raises(full)):
                with self.assertRaisesRegex(HelperError, "disk .* full"):
                    await mgr.export_file(sid, "w.py", store)
            self.assertFalse((await mgr.run(sid, "true")).vm_is_new)
            self.assertEqual((await mgr.export_file(sid, "w.py", store)).name, "w.py")

            # /proc files say size 0 but have content.
            self.assertGreater(
                (await mgr.export_file(sid, "/proc/version", store)).size, 0
            )
            for path in ("a\u2028file_id: b", "a\x85", "a\x0bb"):
                with self.assertRaises(ValueError):
                    await mgr.export_file(sid, path, store)

            # Output that already waits does not extend the time limit.
            handle = mock.Mock(recv=mock.AsyncMock())
            with self.assertRaises(sandbox._Deadline):
                await sandbox._next_event(handle, time.monotonic() - 1)
        finally:
            await mgr.close()
            await store.close()


if __name__ == "__main__":
    unittest.main()
