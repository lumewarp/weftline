"""MicroVM lifecycle and command execution for the workspace plugin."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import math
import os
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from microsandbox import (
    ExecEventType,
    Image,
    ImageNotFoundError,
    InvalidConfigError,
    Network,
    PullPolicy,
    Sandbox,
    SandboxNotFoundError,
    SandboxStatus,
    SecurityProfile,
)

VM_PREFIX = "ws-"
# How long a cancelled call lets a VM finish booting before it is stopped.
BOOT_GRACE_SECONDS = 3.0
# Linux allows 128 KiB for one argument.
MAX_COMMAND_BYTES = 100_000
ACTIVE_STATUSES = frozenset(
    {
        SandboxStatus.STARTING,
        SandboxStatus.RUNNING,
        SandboxStatus.DRAINING,
        SandboxStatus.PAUSED,
    }
)


class WorkspaceError(Exception):
    """Base error for actionable workspace tool failures."""


class ExecTimeoutError(WorkspaceError):
    """Raised when a command exceeds its execution timeout."""


class OutputLimitError(WorkspaceError):
    """Raised when combined stdout/stderr exceeds the total byte cap."""

    def __init__(
        self,
        message: str,
        *,
        stdout: str,
        stderr: str,
        stdout_truncated: bool,
        stderr_truncated: bool,
        vm_is_new: bool,
    ) -> None:
        super().__init__(message)
        self.stdout = stdout
        self.stderr = stderr
        self.stdout_truncated = stdout_truncated
        self.stderr_truncated = stderr_truncated
        self.vm_is_new = vm_is_new


class NoFreeSlotError(WorkspaceError):
    """Raised when all VM slots remain busy past the wait deadline."""


class SessionPreemptedError(WorkspaceError):
    """Raised on an older call terminated because a newer call arrived."""


class VmCrashedError(WorkspaceError):
    """Raised when the microVM dies or fails unexpectedly."""


class VmDiedError(VmCrashedError):
    """Raised when the microVM ended by itself while a command ran."""


class StillStoppingError(WorkspaceError):
    """Raised when the session's earlier VM could not be stopped yet."""


class _Deadline(Exception):
    """The command itself ran out of time (not an SDK call)."""


def _parse_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _parse_float(
    name: str,
    default: float,
    *,
    minimum: float = 0.0,
    maximum: float | None = None,
) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= minimum:
        raise ValueError(f"{name} must be > {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}, got {value}")
    return value


@dataclass(frozen=True)
class SandboxConfig:
    image: str
    image_archive: str = ""
    msb_home: str = ""
    vcpus: int = 1
    memory_mib: int = 1024
    disk_mib: int = 2048
    max_vms: int = 4
    slot_wait_seconds: float = 30.0
    idle_seconds: float = 600.0
    expire_seconds: float = 604800.0
    default_timeout_seconds: int = 60
    max_timeout_seconds: int = 300
    stdout_cap_bytes: int = 32 * 1024
    stderr_cap_bytes: int = 8 * 1024
    total_output_cap_bytes: int = 50 * 1024 * 1024
    stop_timeout_seconds: float = 3.0
    kill_timeout_seconds: float = 3.0
    sdk_timeout_seconds: float = 15.0
    reap_interval_seconds: float = 5.0

    @classmethod
    def from_env(cls) -> SandboxConfig:
        image = os.environ.get("WORKSPACE_IMAGE", "").strip()
        if not image:
            raise ValueError("WORKSPACE_IMAGE must be set")
        image_archive = os.environ.get("WORKSPACE_IMAGE_ARCHIVE", "").strip()
        msb_home = os.environ.get("MSB_HOME", "").strip() or str(
            Path.home() / ".microsandbox"
        )
        vcpus = _parse_int("WORKSPACE_VCPUS", 1, minimum=1)
        memory_mib = _parse_int("WORKSPACE_MEMORY_MIB", 1024, minimum=128)
        disk_mib = _parse_int("WORKSPACE_DISK_MIB", 2048, minimum=256)
        max_vms = _parse_int("WORKSPACE_MAX_VMS", 4, minimum=1)
        slot_wait = _parse_float("WORKSPACE_SLOT_WAIT_SECONDS", 30.0)
        idle_s = _parse_float("WORKSPACE_IDLE_SECONDS", 600.0)
        expire_s = _parse_float("WORKSPACE_EXPIRE_SECONDS", 604800.0)
        default_to = _parse_int("WORKSPACE_DEFAULT_TIMEOUT_SECONDS", 60, minimum=1)
        max_to = _parse_int("WORKSPACE_MAX_TIMEOUT_SECONDS", 300, minimum=1)
        if max_to < default_to:
            raise ValueError(
                f"WORKSPACE_MAX_TIMEOUT_SECONDS ({max_to}) must be >= "
                f"WORKSPACE_DEFAULT_TIMEOUT_SECONDS ({default_to})"
            )
        stdout_cap = _parse_int("WORKSPACE_STDOUT_CAP_BYTES", 32 * 1024, minimum=1)
        stderr_cap = _parse_int("WORKSPACE_STDERR_CAP_BYTES", 8 * 1024, minimum=1)
        total_cap = _parse_int(
            "WORKSPACE_TOTAL_OUTPUT_CAP_BYTES", 50 * 1024 * 1024, minimum=1
        )
        if total_cap < stdout_cap + stderr_cap:
            raise ValueError(
                "WORKSPACE_TOTAL_OUTPUT_CAP_BYTES must be >= stdout + stderr caps"
            )
        stop_to = _parse_float("WORKSPACE_STOP_TIMEOUT_SECONDS", 3.0, maximum=7.0)
        kill_to = _parse_float("WORKSPACE_KILL_TIMEOUT_SECONDS", 3.0, maximum=7.0)
        sdk_to = _parse_float("WORKSPACE_SDK_TIMEOUT_SECONDS", 15.0)
        default_reap = max(0.05, min(5.0, idle_s / 4.0, expire_s / 4.0))
        reap_s = _parse_float("WORKSPACE_REAP_INTERVAL_SECONDS", default_reap)
        return cls(
            image=image,
            image_archive=image_archive,
            msb_home=msb_home,
            vcpus=vcpus,
            memory_mib=memory_mib,
            disk_mib=disk_mib,
            max_vms=max_vms,
            slot_wait_seconds=slot_wait,
            idle_seconds=idle_s,
            expire_seconds=expire_s,
            default_timeout_seconds=default_to,
            max_timeout_seconds=max_to,
            stdout_cap_bytes=stdout_cap,
            stderr_cap_bytes=stderr_cap,
            total_output_cap_bytes=total_cap,
            stop_timeout_seconds=stop_to,
            kill_timeout_seconds=kill_to,
            sdk_timeout_seconds=sdk_to,
            reap_interval_seconds=reap_s,
        )


@dataclass(frozen=True)
class RunResult:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    vm_is_new: bool
    duration_seconds: float


@dataclass
class _Call:
    task: asyncio.Task[RunResult] = field(init=False)
    preempted: bool = False


@dataclass
class _SessionState:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    refcount: int = 0
    has_slot: bool = False
    sandbox: Sandbox | None = None
    last_used: float = 0.0
    latest_call: _Call | None = None
    # SDK calls that change this VM and have not finished, even if given up on.
    pending: set[asyncio.Future[Any]] = field(default_factory=set)
    # The last stop failed: the VM may still run, so it keeps its slot until the
    # reaper or the next call has stopped it.
    dirty: bool = False


def check_kvm() -> None:
    """Fail fast with an actionable message if /dev/kvm is unusable."""
    if not os.path.exists("/dev/kvm") or not os.access("/dev/kvm", os.R_OK | os.W_OK):
        raise RuntimeError(
            "/dev/kvm is missing or not readable/writable; run Docker with "
            '--device /dev/kvm --group-add "$(stat -c %g /dev/kvm)"'
        )


def vm_name(session_id: str) -> str:
    if not isinstance(session_id, str) or not session_id.strip():
        raise ValueError("session_id must be a non-empty string")
    digest = hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:32]
    return f"{VM_PREFIX}{digest}"


def decode_utf8_safe(data: bytes | bytearray, *, truncated: bool) -> str:
    """Decode bytes to UTF-8 without splitting a valid multi-byte char at the cap."""
    raw = bytes(data)
    if truncated and raw:
        # Trim up to 3 trailing bytes if they form an incomplete UTF-8 sequence.
        for back in range(1, min(4, len(raw)) + 1):
            b = raw[-back]
            if b < 0x80:
                break
            if b >= 0xC0:
                expected = 2 if b < 0xE0 else (3 if b < 0xF0 else 4)
                if back < expected:
                    raw = raw[:-back]
                break
    return raw.decode("utf-8", errors="replace")


def _log(event: str, **fields: Any) -> None:
    parts = [f"workspace {event}"]
    for key, value in fields.items():
        parts.append(f"{key}={value}")
    print(" ".join(parts), file=sys.stderr, flush=True)


async def _run_uninterruptible(coro: Awaitable[Any]) -> Any:
    """Run cleanup to completion even if further cancellations arrive."""
    task = asyncio.create_task(coro)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError
    return task.result()


_sdk_calls: set[asyncio.Future[Any]] = set()


def _sdk_call_done(task: asyncio.Future[Any]) -> None:
    _sdk_calls.discard(task)
    if not task.cancelled():
        task.exception()  # nobody may be waiting any more


async def _sdk(call: Awaitable[Any], timeout: float) -> Any:
    """Wait for an SDK call, but never interrupt it.

    An interrupted call can leave the SDK's install lock behind, which blocks every
    session for 30 minutes. After a timeout or cancel it finishes in the background.
    """
    task = asyncio.ensure_future(call)
    _sdk_calls.add(task)
    task.add_done_callback(_sdk_call_done)
    done, _ = await asyncio.wait({task}, timeout=timeout)
    if not done:
        raise asyncio.TimeoutError
    return task.result()


def _change(state: _SessionState, call: Awaitable[Any], timeout: float) -> Any:
    """`_sdk` for a call that changes the session's VM: remembers it until it ends."""
    task = asyncio.ensure_future(call)
    state.pending.add(task)
    task.add_done_callback(state.pending.discard)
    return _sdk(task, timeout)


async def _settle(state: _SessionState, deadline: float) -> bool:
    """Wait for given-up SDK calls, so that they cannot hit a newer VM."""
    while state.pending and (left := deadline - time.monotonic()) > 0:
        await asyncio.wait(set(state.pending), timeout=left)
    return not state.pending


def _incomplete(exc: Exception) -> bool:
    """The VM's creation was cut off: it never ran, and can only be removed."""
    return isinstance(exc, InvalidConfigError) and "incomplete creation" in str(exc)


def _stop_note(outcome: str) -> str:
    """What to tell the model about its files."""
    return {
        "graceful": "The workspace VM was stopped; files are kept.",
        "killed": "The workspace VM did not stop cleanly; files written in its last "
        "seconds may be lost.",
        "failed": "The workspace VM is still being stopped; wait a moment before "
        "the next command.",
    }[outcome]


# Runs in its own process: opening this database here, next to the SQLite inside the
# SDK, corrupts it.
_CLEAR_INSTALL_LOCK = """
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1], timeout=10)
if conn.execute("SELECT 1 FROM sqlite_master WHERE name='maintenance_lease'").fetchone():
    conn.execute("DELETE FROM maintenance_lease WHERE name='install_exclusive'")
    conn.commit()
conn.close()
"""


async def _clear_install_lock(msb_home: str) -> None:
    """Drop the install lock that a killed server may have left. The SDK (0.8.4) has
    no call for this. Safe because only one server uses this directory."""
    db = Path(msb_home) / "db" / "msb.db"
    if not db.exists():
        return
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", _CLEAR_INSTALL_LOCK, str(db)
    )
    if await proc.wait() != 0:
        raise RuntimeError(f"Could not open the microsandbox database {db}")


async def _settled(task: asyncio.Task[Any]) -> None:
    """Wait for a task and ignore how it ended."""
    await asyncio.wait({task})
    if not task.cancelled():
        task.exception()


async def _list_all_sandboxes(sdk_timeout: float) -> list[Sandbox]:
    results: list[Sandbox] = []
    cursor: str | None = None
    while True:
        page = await _sdk(
            Sandbox.list_with(cursor=cursor, limit=100), timeout=sdk_timeout
        )
        results.extend(page.sandboxes)
        if not page.next_cursor:
            break
        cursor = page.next_cursor
    return results


class SandboxManager:
    def __init__(
        self,
        config: SandboxConfig,
        *,
        on_phase: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self.config = config
        self._on_phase = on_phase
        self._activity_dir = Path(config.msb_home) / "workspace-activity"
        self._create_lock = asyncio.Lock()
        self._slot_cond = asyncio.Condition()
        self._slot_holders: set[str] = set()
        self._sessions: dict[str, _SessionState] = {}
        self._reaper_task: asyncio.Task[None] | None = None
        self._closed = False

    async def _phase(self, name: str) -> None:
        if self._on_phase is not None:
            await self._on_phase(name)

    def _get_session(self, name: str) -> _SessionState:
        state = self._sessions.get(name)
        if state is None:
            state = _SessionState()
            self._sessions[name] = state
        return state

    def _prune_session(self, name: str) -> None:
        state = self._sessions.get(name)
        if (
            state is not None
            and state.refcount == 0
            and state.sandbox is None
            and not state.has_slot
            and not state.dirty
            and not state.pending
            and not state.lock.locked()
        ):
            self._sessions.pop(name, None)

    def _touch_activity(self, name: str) -> None:
        self._activity_dir.mkdir(parents=True, exist_ok=True)
        marker = self._activity_dir / name
        marker.touch(exist_ok=True)
        os.utime(marker, None)

    def _get_activity_time(self, name: str) -> float | None:
        marker = self._activity_dir / name
        try:
            return marker.stat().st_mtime
        except FileNotFoundError:
            return None

    def _remove_activity(self, name: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            (self._activity_dir / name).unlink()

    async def start(self) -> None:
        check_kvm()
        msb_path = Path(self.config.msb_home)
        msb_path.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(msb_path, 0o700)
        self._activity_dir.mkdir(parents=True, exist_ok=True)
        await _clear_install_lock(self.config.msb_home)
        await self._ensure_image()
        await self._reap_startup()
        await self._expire_once()
        self._reaper_task = asyncio.create_task(self._reaper_loop())

    async def close(self) -> None:
        self._closed = True
        if self._reaper_task is not None:
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reaper_task
            self._reaper_task = None
        # At once, because Docker waits only 10 s before it kills the server.
        await asyncio.gather(*(self._close_session(n) for n in list(self._sessions)))

    async def _close_session(self, name: str) -> None:
        state = self._sessions[name]
        if state.latest_call is not None:
            state.latest_call.task.cancel()
        async with state.lock:
            await self._stop_and_release(name, state, handle=None, reason="shutdown")
        self._prune_session(name)

    async def _ensure_image(self) -> None:
        try:
            await _sdk(
                Image.get(self.config.image), timeout=self.config.sdk_timeout_seconds
            )
            return
        except ImageNotFoundError:
            pass
        archive = self.config.image_archive
        if not archive or not os.path.isfile(archive):
            raise RuntimeError(
                f"Guest image {self.config.image!r} is not cached in "
                f"{self.config.msb_home} and archive {archive!r} was not found"
            )
        _log("image_loading", image=self.config.image)
        await _sdk(Image.load(archive), timeout=180.0)
        await _sdk(
            Image.get(self.config.image), timeout=self.config.sdk_timeout_seconds
        )
        _log("image_loaded", image=self.config.image)

    async def _reap_startup(self) -> None:
        sandboxes = await _list_all_sandboxes(self.config.sdk_timeout_seconds)
        for sb in sandboxes:
            if not sb.name.startswith(VM_PREFIX):
                continue
            if self._get_activity_time(sb.name) is None:
                self._touch_activity(sb.name)
            try:
                status = await _sdk(
                    sb.status(), timeout=self.config.sdk_timeout_seconds
                )
                if status not in ACTIVE_STATUSES:
                    continue
            except Exception as exc:
                if _incomplete(exc):
                    continue
            # Take it over like a VM of our own, so a failed stop is tried again.
            state = self._get_session(sb.name)
            state.sandbox = sb
            state.has_slot = True
            self._slot_holders.add(sb.name)
            await self._stop_and_release(
                sb.name, state, handle=None, reason="startup_reap"
            )
            self._prune_session(sb.name)

    async def _stop_vm(self, sb: Sandbox, state: _SessionState, deadline: float) -> str:
        """Returns "graceful", "killed" or, if it may still run, "failed"."""

        def budget(limit: float) -> float:
            return max(0.2, min(limit, deadline - time.monotonic()))

        outcome = "killed"
        limit = budget(self.config.stop_timeout_seconds)
        with contextlib.suppress(Exception):
            await _change(state, sb.stop(timeout=limit), limit + 0.5)
            outcome = "graceful"
        if outcome == "killed":
            limit = budget(self.config.kill_timeout_seconds)
            with contextlib.suppress(Exception):
                await _change(state, sb.kill(timeout=limit), limit + 0.5)

        # Believe only the status: a stop can report success while an interrupted
        # boot is still "Starting".
        kill_after = time.monotonic() + (1.0 if outcome == "graceful" else 0.0)
        while True:
            try:
                status = await _sdk(sb.status(), timeout=0.5)
                stopped = status not in ACTIVE_STATUSES
            except Exception as exc:
                stopped = isinstance(exc, SandboxNotFoundError) or _incomplete(exc)
            if stopped and not state.pending:
                return outcome
            now = time.monotonic()
            if now >= deadline:
                return "failed"
            if not stopped and now >= kill_after:
                outcome = "killed"
                with contextlib.suppress(Exception):
                    await _change(state, sb.kill(timeout=0.5), 0.8)
            await asyncio.sleep(0.05)

    async def _release_slot(self, name: str, state: _SessionState) -> None:
        if state.has_slot:
            state.has_slot = False
            async with self._slot_cond:
                self._slot_holders.discard(name)
                self._slot_cond.notify_all()

    async def _stop_and_release(
        self,
        name: str,
        state: _SessionState,
        *,
        handle: Any | None,
        reason: str,
    ) -> str:
        """Stop the VM, if there is one. The slot is released only once it is known
        to be stopped. Returns the same as `_stop_vm`."""
        await self._phase("cleaning_up")
        # With BOOT_GRACE_SECONDS this stays below core's 10 s cancel_grace.
        deadline = time.monotonic() + 5.0
        if handle is not None:
            with contextlib.suppress(Exception):
                await _sdk(handle.kill(), timeout=1.0)
        had_vm = state.sandbox is not None or state.has_slot or state.dirty
        outcome = "graceful"
        if not await _settle(state, deadline):
            outcome = "failed"
        elif had_vm:
            sb = state.sandbox
            if sb is None:
                try:
                    sb = await _sdk(Sandbox.get(name), timeout=1.0)
                except Exception as exc:
                    if not isinstance(exc, SandboxNotFoundError) and not _incomplete(
                        exc
                    ):
                        outcome = "failed"
            if sb is not None:
                outcome = await self._stop_vm(sb, state, deadline)

        if outcome == "failed":
            state.dirty = True
            _log("vm_stop_failed", vm=name, reason=reason)
            return outcome
        if had_vm:
            _log("vm_stopped", vm=name, reason=reason, how=outcome)
        state.dirty = False
        state.sandbox = None
        await self._release_slot(name, state)
        return outcome

    async def _acquire_slot(self, name: str, state: _SessionState) -> None:
        deadline = time.monotonic() + self.config.slot_wait_seconds
        while True:
            evict_name: str | None = None
            async with self._slot_cond:
                if len(self._slot_holders) < self.config.max_vms:
                    self._slot_holders.add(name)
                    state.has_slot = True
                    return
                oldest_time = math.inf
                for candidate in self._slot_holders:
                    if candidate == name:
                        continue
                    c_state = self._sessions.get(candidate)
                    if (
                        c_state is not None
                        and c_state.refcount == 0
                        and not c_state.lock.locked()
                        and c_state.sandbox is not None
                        and not c_state.dirty
                        and c_state.last_used < oldest_time
                    ):
                        oldest_time = c_state.last_used
                        evict_name = candidate
                if evict_name is None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise NoFreeSlotError(
                            f"All {self.config.max_vms} workspace VM slots are busy; "
                            "please retry shortly."
                        )
                    try:
                        await asyncio.wait_for(
                            self._slot_cond.wait(), timeout=remaining
                        )
                    except asyncio.TimeoutError as exc:
                        raise NoFreeSlotError(
                            f"All {self.config.max_vms} workspace VM slots are busy; "
                            "please retry shortly."
                        ) from exc
                    continue

            c_state = self._sessions.get(evict_name)
            if c_state is None or c_state.refcount > 0 or c_state.lock.locked():
                continue
            async with c_state.lock:
                if c_state.refcount == 0 and c_state.sandbox is not None:
                    await _run_uninterruptible(
                        self._stop_and_release(
                            evict_name, c_state, handle=None, reason="slot_evict"
                        )
                    )
            self._prune_session(evict_name)

    async def _boot(self, state: _SessionState, booting: Awaitable[Sandbox]) -> None:
        """Set `state.sandbox`. A cancelled create would leave a VM that never starts,
        so let it finish; the caller stops the VM afterwards."""
        task = asyncio.ensure_future(booting)
        try:
            state.sandbox = await _change(state, task, self.config.sdk_timeout_seconds)
        except asyncio.CancelledError:
            await _run_uninterruptible(
                _settle(state, time.monotonic() + BOOT_GRACE_SECONDS)
            )
            if task.done() and not task.cancelled() and task.exception() is None:
                state.sandbox = task.result()
            raise

    async def _ensure_vm(self, name: str, state: _SessionState) -> tuple[Sandbox, bool]:
        if state.sandbox is not None:
            try:
                await _change(
                    state,
                    state.sandbox.ensure_running(),
                    self.config.sdk_timeout_seconds,
                )
                return state.sandbox, False
            except Exception as exc:
                # VM crashed or was killed while idle; clear handle and reboot it.
                state.sandbox = None
                if state.pending:
                    raise VmCrashedError("Workspace VM does not respond.") from exc

        async with self._create_lock:
            existing: Sandbox | None = None
            try:
                existing = await _sdk(
                    Sandbox.get(name), timeout=self.config.sdk_timeout_seconds
                )
            except SandboxNotFoundError:
                existing = None

            if existing is not None:
                await self._phase("starting")
                status = await _sdk(
                    existing.status(), timeout=self.config.sdk_timeout_seconds
                )
                if status in ACTIVE_STATUSES:
                    # Stop any stale running instance before taking ownership cleanly.
                    deadline = time.monotonic() + 5.0
                    if await self._stop_vm(existing, state, deadline) == "failed":
                        raise VmCrashedError("The earlier workspace VM did not stop.")
                try:
                    await self._boot(state, Sandbox.start(name))
                    _log("vm_started", vm=name)
                    return state.sandbox, False
                except InvalidConfigError as exc:
                    # The server died while creating it: it never ran a command,
                    # so there are no files to lose.
                    if not _incomplete(exc):
                        raise
                    _log("vm_deleted", vm=name, reason="incomplete_creation")
                    await _change(
                        state, Sandbox.remove(name), self.config.sdk_timeout_seconds
                    )

            await self._phase("creating")
            await self._boot(
                state,
                Sandbox.create(
                    name,
                    image=Image.oci(self.config.image, root_disk=self.config.disk_mib),
                    cpus=self.config.vcpus,
                    memory=self.config.memory_mib,
                    network=Network.none(),
                    security=SecurityProfile.RESTRICTED,
                    pull_policy=PullPolicy.NEVER,
                ),
            )
            _log("vm_created", vm=name)
            return state.sandbox, True

    async def run(
        self,
        session_id: str,
        command: str,
        timeout_seconds: int | None = None,
    ) -> RunResult:
        if self._closed:
            raise WorkspaceError("The workspace server is shutting down.")
        name = vm_name(session_id)
        timeout = (
            self.config.default_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )
        if not isinstance(timeout, int) or isinstance(timeout, bool):
            raise ValueError("timeout_seconds must be an integer")
        if timeout < 1 or timeout > self.config.max_timeout_seconds:
            raise ValueError(
                f"timeout_seconds must be between 1 and {self.config.max_timeout_seconds}"
            )

        if len(command.encode("utf-8")) > MAX_COMMAND_BYTES:
            raise ValueError(
                f"command is longer than {MAX_COMMAND_BYTES} bytes; write large "
                "content to files under /work in several smaller calls"
            )

        state = self._get_session(name)
        state.refcount += 1
        older = state.latest_call
        call = _Call()
        state.latest_call = call
        if older is not None:
            # Core runs one call per session, so it has given the older one up.
            older.preempted = True
            older.task.cancel()
        call.task = asyncio.create_task(
            self._run_in_session(name, state, call, command, timeout)
        )
        try:
            return await asyncio.shield(call.task)
        except asyncio.CancelledError:
            call.task.cancel()
            await _run_uninterruptible(_settled(call.task))
            if asyncio.current_task().cancelling():  # type: ignore[union-attr]
                raise
            if call.preempted:
                raise SessionPreemptedError(
                    "Command was terminated because a newer command arrived for "
                    "this session."
                ) from None
            raise WorkspaceError("The workspace server is shutting down.") from None
        finally:
            if state.latest_call is call:
                state.latest_call = None
            state.refcount -= 1
            self._prune_session(name)
            async with self._slot_cond:
                self._slot_cond.notify_all()

    async def _run_in_session(
        self, name: str, state: _SessionState, call: _Call, command: str, timeout: int
    ) -> RunResult:
        await self._phase("waiting_lock")
        async with state.lock:
            handle: Any | None = None
            vm_is_new = False
            stdout_buf = bytearray()
            stderr_buf = bytearray()
            stdout_truncated = False
            stderr_truncated = False
            total_bytes = 0
            started_at = time.monotonic()
            try:
                if state.dirty or state.pending:
                    outcome = await self._stop_and_release(
                        name, state, handle=None, reason="retry_stop"
                    )
                    if outcome == "failed":
                        raise StillStoppingError(
                            "The command was not run: the VM of an earlier command "
                            "is still being stopped. Try again in a moment."
                        )
                if not state.has_slot:
                    await self._phase("waiting_slot")
                    await self._acquire_slot(name, state)

                sb, vm_is_new = await self._ensure_vm(name, state)
                state.last_used = time.monotonic()
                self._touch_activity(name)

                await self._phase("starting_exec")
                handle = await _sdk(
                    sb.exec_stream(
                        "/usr/local/bin/ws-run",
                        [command],
                        cwd="/work",
                        user="agent",
                    ),
                    timeout=self.config.sdk_timeout_seconds,
                )

                await self._phase("running_exec")
                exit_code: int | None = None
                deadline = time.monotonic() + timeout
                while exit_code is None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise _Deadline
                    try:
                        event = await asyncio.wait_for(handle.recv(), timeout=remaining)
                    except asyncio.TimeoutError:
                        raise _Deadline from None
                    if event is None:
                        raise VmDiedError(
                            "Workspace VM stopped unexpectedly during execution."
                        )
                    if event.event_type is ExecEventType.STDOUT and event.data:
                        total_bytes += len(event.data)
                        room = self.config.stdout_cap_bytes - len(stdout_buf)
                        if room > 0:
                            stdout_buf.extend(event.data[:room])
                        if len(event.data) > max(room, 0):
                            stdout_truncated = True
                    elif event.event_type is ExecEventType.STDERR and event.data:
                        total_bytes += len(event.data)
                        room = self.config.stderr_cap_bytes - len(stderr_buf)
                        if room > 0:
                            stderr_buf.extend(event.data[:room])
                        if len(event.data) > max(room, 0):
                            stderr_truncated = True
                    elif event.event_type is ExecEventType.EXITED:
                        exit_code = int(event.code or 0)
                        break
                    elif event.event_type is ExecEventType.FAILED:
                        detail = (event.data or b"").decode("utf-8", errors="replace")
                        raise VmCrashedError(f"Workspace exec failed: {detail}")

                    if total_bytes > self.config.total_output_cap_bytes:
                        raise OutputLimitError(
                            f"Output exceeded {self.config.total_output_cap_bytes} "
                            "bytes.",
                            stdout=decode_utf8_safe(
                                stdout_buf, truncated=stdout_truncated
                            ),
                            stderr=decode_utf8_safe(
                                stderr_buf, truncated=stderr_truncated
                            ),
                            stdout_truncated=stdout_truncated,
                            stderr_truncated=stderr_truncated,
                            vm_is_new=vm_is_new,
                        )

                if exit_code == 125 and stderr_buf.startswith(b"ws-run: cannot start"):
                    raise VmCrashedError(
                        "The command did not start: earlier background processes "
                        "fill the workspace VM. Run the command again."
                    )

                duration = time.monotonic() - started_at
                state.last_used = time.monotonic()
                self._touch_activity(name)
                _log(
                    "command_finished",
                    vm=name,
                    exit_code=exit_code,
                    duration_s=f"{duration:.3f}",
                )
                return RunResult(
                    exit_code=exit_code,
                    stdout=decode_utf8_safe(stdout_buf, truncated=stdout_truncated),
                    stderr=decode_utf8_safe(stderr_buf, truncated=stderr_truncated),
                    stdout_truncated=stdout_truncated,
                    stderr_truncated=stderr_truncated,
                    vm_is_new=vm_is_new,
                    duration_seconds=duration,
                )
            except asyncio.CancelledError:
                reason = "preempted" if call.preempted else "cancelled"
                await _run_uninterruptible(
                    self._stop_and_release(name, state, handle=handle, reason=reason)
                )
                raise
            except (NoFreeSlotError, StillStoppingError):
                raise
            except Exception as exc:
                reason = {
                    _Deadline: "timeout",
                    OutputLimitError: "output_limit",
                    VmCrashedError: "crashed",
                    VmDiedError: "crashed",
                }.get(type(exc), "error")
                outcome = await _run_uninterruptible(
                    self._stop_and_release(name, state, handle=handle, reason=reason)
                )
                if isinstance(exc, VmDiedError) and outcome == "graceful":
                    outcome = "killed"
                note = _stop_note(outcome)
                if isinstance(exc, _Deadline):
                    raise ExecTimeoutError(
                        f"Command timed out after {timeout}s. {note}"
                    ) from exc
                if isinstance(exc, (OutputLimitError, VmCrashedError)):
                    exc.args = (f"{exc} {note}",)
                    raise
                raise VmCrashedError(
                    f"Workspace VM failed ({type(exc).__name__}). {note} Retry to "
                    "boot it again."
                ) from exc

    async def _idle_once(self) -> None:
        now = time.monotonic()
        for name in list(self._sessions):
            state = self._sessions.get(name)
            if state is None or state.refcount > 0 or state.lock.locked():
                continue
            async with state.lock:
                idle = now - state.last_used >= self.config.idle_seconds
                if state.refcount == 0 and (
                    state.dirty or (state.sandbox is not None and idle)
                ):
                    await _run_uninterruptible(
                        self._stop_and_release(
                            name,
                            state,
                            handle=None,
                            reason="retry_stop" if state.dirty else "idle",
                        )
                    )
            self._prune_session(name)

    async def _expire_once(self) -> None:
        now_wall = time.time()
        try:
            sandboxes = await _list_all_sandboxes(self.config.sdk_timeout_seconds)
        except Exception:
            return
        for sb in sandboxes:
            name = sb.name
            if not name.startswith(VM_PREFIX):
                continue
            last_wall = self._get_activity_time(name)
            if last_wall is None:
                self._touch_activity(name)
                continue
            if now_wall - last_wall < self.config.expire_seconds:
                continue
            state = self._get_session(name)
            if state.refcount > 0 or state.lock.locked() or state.sandbox is not None:
                self._prune_session(name)
                continue
            async with state.lock:
                latest_wall = self._get_activity_time(name)
                if (
                    state.refcount == 0
                    and state.sandbox is None
                    and not state.has_slot
                    and not state.pending
                    and latest_wall is not None
                    and time.time() - latest_wall >= self.config.expire_seconds
                ):
                    try:
                        status = await _sdk(
                            sb.status(), timeout=self.config.sdk_timeout_seconds
                        )
                        # A call may have arrived during the wait.
                        if status in ACTIVE_STATUSES or state.refcount > 0:
                            continue
                        await _change(
                            state, Sandbox.remove(name), self.config.sdk_timeout_seconds
                        )
                        self._remove_activity(name)
                        _log("vm_deleted", vm=name, reason="expired")
                    except SandboxNotFoundError:
                        self._remove_activity(name)
                    except Exception:
                        pass
            self._prune_session(name)

    async def _reaper_loop(self) -> None:
        expiry_interval = min(600.0, self.config.expire_seconds / 4)
        next_expiry = 0.0
        while not self._closed:
            await asyncio.sleep(self.config.reap_interval_seconds)
            if self._closed:
                break
            try:
                await self._idle_once()
                if time.monotonic() >= next_expiry:
                    await self._expire_once()
                    next_expiry = time.monotonic() + expiry_interval
            except Exception as exc:
                _log("reaper_failed", error=type(exc).__name__)
