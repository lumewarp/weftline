"""MicroVM lifecycle and command execution for the workspace plugin."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import math
import os
import posixpath
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, TypeVar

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
    Stdin,
)

from files import (
    CHUNK_SIZE,
    FileStore,
    FileTooLargeError,
    StorageFullError,
    _parse_float,
    _parse_int,
    _run_uninterruptible,
    sanitize_filename,
)

T = TypeVar("T")

VM_PREFIX = "ws-"
# How long a cancelled call lets a VM finish booting before it is stopped.
BOOT_GRACE_SECONDS = 3.0
# Linux allows 128 KiB for one argument.
MAX_COMMAND_BYTES = 100_000
MAX_PATH_BYTES = 4096
MAX_VIEW_IMAGE_BYTES = 5 * 1024 * 1024
_HELPER_STDERR_CAP = 16 * 1024
_HELPER_STDOUT_META_CAP = 16 * 1024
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


class HelperError(WorkspaceError):
    """Raised when the in-VM file/image helper reports a normal error (VM stays up)."""


class _Deadline(Exception):
    """The command itself ran out of time (not an SDK call)."""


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
    file_timeout_seconds: int = 120
    view_timeout_seconds: int = 30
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
        file_to = _parse_int("WORKSPACE_FILE_TIMEOUT_SECONDS", 120, minimum=1)
        view_to = _parse_int("WORKSPACE_VIEW_TIMEOUT_SECONDS", 30, minimum=1)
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
            file_timeout_seconds=file_to,
            view_timeout_seconds=view_to,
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


@dataclass(frozen=True)
class ImportResult:
    path: str
    size: int
    replaced: bool
    vm_is_new: bool


@dataclass(frozen=True)
class ExportResult:
    path: str
    file_id: str
    name: str
    size: int
    vm_is_new: bool


@dataclass(frozen=True)
class ViewResult:
    path: str
    orig_width: int
    orig_height: int
    width: int
    height: int
    mime_type: str
    data: bytes
    vm_is_new: bool


@dataclass
class _Call:
    task: asyncio.Task[Any] = field(init=False)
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


def _validate_guest_path(path: str, *, allow_empty: bool = False) -> str:
    if not isinstance(path, str):
        raise ValueError("path must be a string")
    if not path and not allow_empty:
        raise ValueError("path must not be empty")
    # The path is one line of the reply, also for readers that know more line breaks.
    if "\x00" in path or len(f"{path}.".splitlines()) > 1:
        raise ValueError("path must not contain null or line break characters")
    if len(path.encode("utf-8")) > MAX_PATH_BYTES:
        raise ValueError(f"path is longer than {MAX_PATH_BYTES} bytes")
    return path


def _resolve_guest_path(path: str) -> str:
    raw = path if posixpath.isabs(path) else posixpath.join("/work", path)
    return posixpath.normpath(raw)


def _check_image_signature(mime_type: str, data: bytes) -> bool:
    if mime_type == "image/png":
        return data.startswith(b"\x89PNG\r\n\x1a\n")
    if mime_type == "image/jpeg":
        return data.startswith(b"\xff\xd8\xff")
    return False


# Runs inside the guest VM as `python3 -I -c <_GUEST_HELPER> <cmd> ...` under user `agent`.
# Keeping it on the server lets existing VMs built from the old guest image work unchanged.
_GUEST_HELPER = r"""
import io, json, os, stat, sys, tempfile, warnings

def fail(msg):
    sys.stderr.write(str(msg).rstrip("\n") + "\n")
    sys.stderr.flush()
    sys.exit(2)

def resolve(p):
    return os.path.normpath(p if os.path.isabs(p) else os.path.join("/work", p))

def open_regular(path, max_bytes):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    except OSError as exc:
        fail(f"Cannot open {path}: {exc.strerror or exc}")
    try:
        st = os.fstat(fd)
        mode = st.st_mode
        if stat.S_ISDIR(mode):
            fail(f"Path is a directory, not a regular file: {path}")
        if stat.S_ISFIFO(mode):
            fail(f"Path is a FIFO (named pipe), not a regular file: {path}")
        if stat.S_ISCHR(mode) or stat.S_ISBLK(mode):
            fail(f"Path is a device, not a regular file: {path}")
        if stat.S_ISSOCK(mode):
            fail(f"Path is a socket, not a regular file: {path}")
        if not stat.S_ISREG(mode):
            fail(f"Path is not a regular file: {path}")
        if st.st_size > max_bytes:
            fail(f"File is too large ({st.st_size} bytes; limit is {max_bytes} bytes): {path}")
        return fd
    except BaseException:
        os.close(fd)
        raise

def cmd_import(dest_path, file_name, expected_size):
    is_dir_hint = (dest_path == "") or dest_path.endswith("/")
    base = "/work" if dest_path == "" else (
        dest_path if os.path.isabs(dest_path) else os.path.join("/work", dest_path)
    )
    if is_dir_hint:
        if os.path.lexists(base) and not os.path.isdir(base):
            fail(f"Path is not a directory: {base}")
        target = os.path.normpath(os.path.join(base, file_name))
    elif os.path.isdir(base):
        target = os.path.normpath(os.path.join(base, file_name))
    else:
        target = os.path.normpath(base)

    replaced = False
    try:
        st = os.lstat(target)
        if stat.S_ISDIR(st.st_mode):
            fail(f"Target path is a directory: {target}")
        if not stat.S_ISREG(st.st_mode):
            fail(f"Target exists and is not a regular file: {target}")
        replaced = True
    except FileNotFoundError:
        pass
    except OSError as exc:
        fail(f"Cannot inspect target {target}: {exc.strerror or exc}")

    parent = os.path.dirname(target) or "/"
    try:
        os.makedirs(parent, exist_ok=True)
    except OSError as exc:
        fail(f"Cannot create parent directory {parent}: {exc.strerror or exc}")

    fd = None
    tmp = None
    try:
        # Left by an import that was killed. A session has one call at a time.
        for entry in os.listdir(parent):
            if entry.startswith(".ws-import-"):
                os.unlink(os.path.join(parent, entry))
        fd, tmp = tempfile.mkstemp(prefix=".ws-import-", dir=parent)
        os.fchmod(fd, 0o644)
        total = 0
        stdin = sys.stdin.buffer
        while True:
            chunk = stdin.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > expected_size:
                fail(f"Transfer exceeded expected size of {expected_size} bytes")
            view = memoryview(chunk)
            while view:
                written = os.write(fd, view)
                view = view[written:]
        if total != expected_size:
            fail(f"Incomplete transfer: expected {expected_size} bytes, got {total}")
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(tmp, target)
        tmp = None
        try:
            dfd = os.open(parent, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
        os.sync()
    except SystemExit:
        if fd is not None:
            try: os.close(fd)
            except OSError: pass
        if tmp is not None:
            try: os.unlink(tmp)
            except OSError: pass
        raise
    except OSError as exc:
        if fd is not None:
            try: os.close(fd)
            except OSError: pass
        if tmp is not None:
            try: os.unlink(tmp)
            except OSError: pass
        fail(f"Cannot write {target}: {exc.strerror or exc}")

    sys.stdout.write(json.dumps({"path": target, "size": total, "replaced": replaced}) + "\n")
    sys.stdout.flush()

def cmd_export(src_path, max_bytes):
    path = resolve(src_path)
    fd = open_regular(path, max_bytes)
    total = 0
    out = sys.stdout.buffer
    try:
        before = os.fstat(fd)
        while True:
            want = min(65536, max_bytes - total + 1)
            chunk = os.read(fd, want)
            if not chunk:
                break
            if total + len(chunk) > max_bytes:
                fail(f"File grew past the {max_bytes}-byte limit while reading: {path}")
            out.write(chunk)
            total += len(chunk)
        after = os.fstat(fd)
        # Files in /proc have content but size 0.
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns) or (
            after.st_size not in (0, total)
        ):
            fail(f"File changed while it was read. Wait for its writer, or copy it first: {path}")
        out.flush()
        sys.stderr.write(f"sent {total}\n")
    except OSError as exc:
        fail(f"Cannot read {path}: {exc.strerror or exc}")
    finally:
        os.close(fd)

def cmd_view(src_path, max_input_bytes, max_output_bytes):
    path = resolve(src_path)
    fd = open_regular(path, max_input_bytes)
    raw = bytearray()
    try:
        while True:
            want = min(65536, max_input_bytes - len(raw) + 1)
            chunk = os.read(fd, want)
            if not chunk:
                break
            if len(raw) + len(chunk) > max_input_bytes:
                fail(f"File grew past the {max_input_bytes}-byte limit while reading: {path}")
            raw.extend(chunk)
    except OSError as exc:
        fail(f"Cannot read {path}: {exc.strerror or exc}")
    finally:
        os.close(fd)

    if not raw:
        fail(f"File is empty, not an image: {path}")

    from PIL import Image, ImageOps, UnidentifiedImageError
    Image.MAX_IMAGE_PIXELS = 40_000_000
    warnings.simplefilter("error", Image.DecompressionBombWarning)

    try:
        with Image.open(io.BytesIO(raw)) as im:
            if getattr(im, "n_frames", 1) > 1:
                im.seek(0)
            im = ImageOps.exif_transpose(im)
            im.load()
            orig_w, orig_h = im.size
            if max(orig_w, orig_h) > 1568:
                im.thumbnail((1568, 1568), Image.Resampling.LANCZOS)
            sent_w, sent_h = im.size

            png_im = im if im.mode in ("1", "L", "LA", "RGB", "RGBA", "P") else im.convert("RGB")
            buf = io.BytesIO()
            png_im.save(buf, format="PNG")
            png_bytes = buf.getvalue()

            if len(png_bytes) <= 1024 * 1024:
                out_bytes = png_bytes
                mime = "image/png"
            else:
                if im.mode in ("RGBA", "LA") or (im.mode == "P" and "transparency" in im.info):
                    rgba = im.convert("RGBA")
                    rgb = Image.new("RGB", rgba.size, (255, 255, 255))
                    rgb.paste(rgba, mask=rgba.split()[3])
                elif im.mode != "RGB":
                    rgb = im.convert("RGB")
                else:
                    rgb = im
                out_bytes = b""
                for q in (85, 70, 50, 30):
                    jbuf = io.BytesIO()
                    rgb.save(jbuf, format="JPEG", quality=q, optimize=True)
                    out_bytes = jbuf.getvalue()
                    if len(out_bytes) <= max_output_bytes:
                        break
                mime = "image/jpeg"
    except (Image.DecompressionBombError, Image.DecompressionBombWarning):
        fail(f"Image is too large in pixel dimensions (decompression bomb limit): {path}")
    except UnidentifiedImageError:
        fail(f"File is not a supported image: {path}")
    except (OSError, ValueError, SyntaxError) as exc:
        fail(f"Image could not be decoded ({exc}): {path}")

    if len(out_bytes) > max_output_bytes:
        fail(f"Re-encoded image ({len(out_bytes)} bytes) exceeds {max_output_bytes}-byte limit")

    header = json.dumps({
        "path": path,
        "orig_width": orig_w,
        "orig_height": orig_h,
        "width": sent_w,
        "height": sent_h,
        "mime": mime,
        "size": len(out_bytes),
    }) + "\n"
    out = sys.stdout.buffer
    out.write(header.encode("utf-8"))
    out.write(out_bytes)
    out.flush()

cmd = sys.argv[1]
if cmd == "import":
    cmd_import(sys.argv[2], sys.argv[3], int(sys.argv[4]))
elif cmd == "export":
    cmd_export(sys.argv[2], int(sys.argv[3]))
elif cmd == "view":
    cmd_view(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
else:
    fail(f"Unknown helper command: {cmd}")
"""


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


async def _next_event(handle: Any, deadline: float) -> Any:
    """The next output or exit event of a program in the VM."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:  # output that already waits would never time out
        raise _Deadline
    try:
        event = await asyncio.wait_for(handle.recv(), timeout=remaining)
    except asyncio.TimeoutError:
        raise _Deadline from None
    if event is None:
        raise VmDiedError("Workspace VM stopped unexpectedly during execution.")
    if event.event_type is ExecEventType.FAILED:
        detail = (event.data or b"").decode("utf-8", errors="replace")
        raise VmCrashedError(f"Workspace exec failed: {detail}")
    return event


def _add_capped(buf: bytearray, data: bytes, cap: int) -> bool:
    """Keep only the first `cap` bytes. Returns whether something was dropped."""
    room = max(0, cap - len(buf))
    buf.extend(data[:room])
    return len(data) > room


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

    async def _submit_call(
        self,
        session_id: str,
        timeout: int,
        exec_fn: Callable[
            [str, Sandbox, bool, int, Callable[[Any], None]], Awaitable[T]
        ],
    ) -> T:
        if self._closed:
            raise WorkspaceError("The workspace server is shutting down.")
        name = vm_name(session_id)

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
            self._run_in_session(name, state, call, timeout, exec_fn)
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
        self,
        name: str,
        state: _SessionState,
        call: _Call,
        timeout: int,
        exec_fn: Callable[
            [str, Sandbox, bool, int, Callable[[Any], None]], Awaitable[T]
        ],
    ) -> T:
        await self._phase("waiting_lock")
        async with state.lock:
            handle: Any | None = None

            def set_handle(h: Any) -> None:
                nonlocal handle
                handle = h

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

                result = await exec_fn(name, sb, vm_is_new, timeout, set_handle)
                state.last_used = time.monotonic()
                self._touch_activity(name)
                return result
            except asyncio.CancelledError:
                reason = "preempted" if call.preempted else "cancelled"
                await _run_uninterruptible(
                    self._stop_and_release(name, state, handle=handle, reason=reason)
                )
                raise
            except (NoFreeSlotError, StillStoppingError):
                raise
            except HelperError:
                # Normal file/image helper error: VM stays running and usable.
                state.last_used = time.monotonic()
                self._touch_activity(name)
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

    async def run(
        self,
        session_id: str,
        command: str,
        timeout_seconds: int | None = None,
    ) -> RunResult:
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

        async def _exec(
            name: str,
            sb: Sandbox,
            vm_is_new: bool,
            to: int,
            set_handle: Callable[[Any], None],
        ) -> RunResult:
            stdout_buf = bytearray()
            stderr_buf = bytearray()
            stdout_truncated = False
            stderr_truncated = False
            total_bytes = 0
            started_at = time.monotonic()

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
            set_handle(handle)

            await self._phase("running_exec")
            exit_code: int | None = None
            deadline = time.monotonic() + to
            while exit_code is None:
                event = await _next_event(handle, deadline)
                if event.event_type is ExecEventType.STDOUT and event.data:
                    total_bytes += len(event.data)
                    if _add_capped(
                        stdout_buf, event.data, self.config.stdout_cap_bytes
                    ):
                        stdout_truncated = True
                elif event.event_type is ExecEventType.STDERR and event.data:
                    total_bytes += len(event.data)
                    if _add_capped(
                        stderr_buf, event.data, self.config.stderr_cap_bytes
                    ):
                        stderr_truncated = True
                elif event.event_type is ExecEventType.EXITED:
                    exit_code = int(event.code or 0)
                    break

                if total_bytes > self.config.total_output_cap_bytes:
                    raise OutputLimitError(
                        f"Output exceeded {self.config.total_output_cap_bytes} bytes.",
                        stdout=decode_utf8_safe(stdout_buf, truncated=stdout_truncated),
                        stderr=decode_utf8_safe(stderr_buf, truncated=stderr_truncated),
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

        return await self._submit_call(session_id, timeout, _exec)

    async def _start_helper(
        self, sb: Sandbox, set_handle: Callable[[Any], None], stdin: Stdin, *args: str
    ) -> Any:
        await self._phase("starting_exec")
        handle = await _sdk(
            sb.exec_stream(
                "python3",
                ["-I", "-c", _GUEST_HELPER, *args],
                cwd="/work",
                user="agent",
                stdin=stdin,
            ),
            timeout=self.config.sdk_timeout_seconds,
        )
        set_handle(handle)
        await self._phase("running_exec")
        return handle

    async def import_file(
        self,
        session_id: str,
        fh: BinaryIO,
        file_name: str,
        expected_size: int,
        dest_path: str,
        *,
        timeout_seconds: int | None = None,
    ) -> ImportResult:
        _validate_guest_path(dest_path, allow_empty=True)
        safe_name = sanitize_filename(file_name)
        timeout = (
            self.config.file_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )

        async def _exec(
            name: str,
            sb: Sandbox,
            vm_is_new: bool,
            to: int,
            set_handle: Callable[[Any], None],
        ) -> ImportResult:
            started_at = time.monotonic()
            handle = await self._start_helper(
                sb,
                set_handle,
                Stdin.pipe(),
                "import",
                dest_path,
                safe_name,
                str(expected_size),
            )
            sink = handle.take_stdin()
            deadline = time.monotonic() + to
            stdout_buf = bytearray()
            stderr_buf = bytearray()

            async def feed_stdin() -> None:
                # Closing after a failed read ends the helper too: it checks the length.
                with contextlib.suppress(Exception):
                    while chunk := await asyncio.to_thread(fh.read, CHUNK_SIZE):
                        await sink.write(chunk)
                with contextlib.suppress(Exception):
                    await sink.close()

            # A helper that failed early stops reading: then the write fails or hangs,
            # and its exit below says why.
            feeder = asyncio.create_task(feed_stdin())
            try:
                exit_code: int | None = None
                while exit_code is None:
                    event = await _next_event(handle, deadline)
                    if event.event_type is ExecEventType.STDOUT and event.data:
                        _add_capped(stdout_buf, event.data, _HELPER_STDOUT_META_CAP)
                    elif event.event_type is ExecEventType.STDERR and event.data:
                        _add_capped(stderr_buf, event.data, _HELPER_STDERR_CAP)
                    elif event.event_type is ExecEventType.EXITED:
                        exit_code = int(event.code or 0)
            finally:
                feeder.cancel()
                await _run_uninterruptible(_settled(feeder))

            if exit_code != 0:
                msg = stderr_buf.decode("utf-8", errors="replace").strip()
                raise HelperError(msg or f"Import failed (exit code {exit_code}).")

            try:
                meta = json.loads(stdout_buf.decode("utf-8"))
                out_path = str(meta["path"])
                out_size = int(meta["size"])
                replaced = bool(meta["replaced"])
            except Exception as exc:
                raise VmCrashedError(
                    "Workspace import helper returned invalid metadata."
                ) from exc
            if out_size != expected_size:
                raise VmCrashedError(
                    f"Workspace import size mismatch: expected {expected_size}, got {out_size}."
                )

            duration = time.monotonic() - started_at
            _log(
                "import_finished",
                vm=name,
                size=out_size,
                duration_s=f"{duration:.3f}",
            )
            return ImportResult(
                path=out_path,
                size=out_size,
                replaced=replaced,
                vm_is_new=vm_is_new,
            )

        return await self._submit_call(session_id, timeout, _exec)

    async def export_file(
        self,
        session_id: str,
        src_path: str,
        file_store: FileStore,
        *,
        max_bytes: int | None = None,
        timeout_seconds: int | None = None,
    ) -> ExportResult:
        _validate_guest_path(src_path, allow_empty=False)
        resolved = _resolve_guest_path(src_path)
        out_name = sanitize_filename(posixpath.basename(resolved))
        limit = file_store.config.max_bytes if max_bytes is None else max_bytes
        timeout = (
            self.config.file_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )

        async def _exec(
            name: str,
            sb: Sandbox,
            vm_is_new: bool,
            to: int,
            set_handle: Callable[[Any], None],
        ) -> ExportResult:
            started_at = time.monotonic()
            stderr_buf = bytearray()
            pending = bytearray()
            exit_code: int | None = None

            async with file_store.open_writer(out_name, max_bytes=limit) as writer:
                handle = await self._start_helper(
                    sb, set_handle, Stdin.null(), "export", src_path, str(limit)
                )
                deadline = time.monotonic() + to
                try:
                    while exit_code is None:
                        event = await _next_event(handle, deadline)
                        if event.event_type is ExecEventType.STDOUT and event.data:
                            pending.extend(event.data)
                        elif event.event_type is ExecEventType.STDERR and event.data:
                            _add_capped(stderr_buf, event.data, _HELPER_STDERR_CAP)
                        elif event.event_type is ExecEventType.EXITED:
                            exit_code = int(event.code or 0)
                        if len(pending) >= CHUNK_SIZE or exit_code is not None:
                            await writer.write(bytes(pending))
                            pending.clear()
                except (StorageFullError, FileTooLargeError):
                    with contextlib.suppress(Exception):
                        await _sdk(handle.kill(), timeout=1.0)
                    raise

                if exit_code != 0:
                    msg = stderr_buf.decode("utf-8", errors="replace").strip()
                    raise HelperError(msg or f"Export failed (exit code {exit_code}).")
                # Something in the VM may have ended the helper halfway.
                if bytes(stderr_buf).strip() != f"sent {writer.size}".encode():
                    raise HelperError("The file was not read completely. Try again.")
                meta = await writer.commit()

            duration = time.monotonic() - started_at
            _log(
                "export_finished",
                vm=name,
                file_id=meta.id,
                size=meta.size,
                duration_s=f"{duration:.3f}",
            )
            return ExportResult(
                path=resolved,
                file_id=meta.id,
                name=meta.name,
                size=meta.size,
                vm_is_new=vm_is_new,
            )

        async def _exec_with_limits(*args: Any) -> ExportResult:
            # Our own limit or disk, not a failure of the VM: it stays up.
            try:
                return await _exec(*args)
            except (StorageFullError, FileTooLargeError) as exc:
                raise HelperError(str(exc)) from exc

        return await self._submit_call(session_id, timeout, _exec_with_limits)

    async def view_image(
        self,
        session_id: str,
        src_path: str,
        *,
        max_input_bytes: int = 100 * 1024 * 1024,
        timeout_seconds: int | None = None,
    ) -> ViewResult:
        _validate_guest_path(src_path, allow_empty=False)
        timeout = (
            self.config.view_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )
        stdout_limit = MAX_VIEW_IMAGE_BYTES + 4096

        async def _exec(
            name: str,
            sb: Sandbox,
            vm_is_new: bool,
            to: int,
            set_handle: Callable[[Any], None],
        ) -> ViewResult:
            started_at = time.monotonic()
            handle = await self._start_helper(
                sb,
                set_handle,
                Stdin.null(),
                "view",
                src_path,
                str(max_input_bytes),
                str(MAX_VIEW_IMAGE_BYTES),
            )
            deadline = time.monotonic() + to
            stdout_buf = bytearray()
            stderr_buf = bytearray()
            exit_code: int | None = None

            while exit_code is None:
                event = await _next_event(handle, deadline)
                if event.event_type is ExecEventType.STDOUT and event.data:
                    if _add_capped(stdout_buf, event.data, stdout_limit):
                        raise VmCrashedError(
                            f"Image output exceeded {MAX_VIEW_IMAGE_BYTES}-byte limit."
                        )
                elif event.event_type is ExecEventType.STDERR and event.data:
                    _add_capped(stderr_buf, event.data, _HELPER_STDERR_CAP)
                elif event.event_type is ExecEventType.EXITED:
                    exit_code = int(event.code or 0)

            if exit_code != 0:
                msg = stderr_buf.decode("utf-8", errors="replace").strip()
                raise HelperError(
                    msg or f"Could not view image (exit code {exit_code})."
                )

            nl = stdout_buf.find(b"\n")
            if nl < 0:
                raise VmCrashedError("Workspace view helper returned malformed output.")
            try:
                header = json.loads(stdout_buf[:nl].decode("utf-8"))
                out_path = str(header["path"])
                orig_w = int(header["orig_width"])
                orig_h = int(header["orig_height"])
                sent_w = int(header["width"])
                sent_h = int(header["height"])
                mime = str(header["mime"])
                expected_len = int(header["size"])
            except Exception as exc:
                raise VmCrashedError(
                    "Workspace view helper returned invalid image metadata."
                ) from exc

            img_bytes = bytes(stdout_buf[nl + 1 :])
            if (
                mime not in ("image/png", "image/jpeg")
                or orig_w <= 0
                or orig_h <= 0
                or sent_w <= 0
                or sent_h <= 0
                or expected_len <= 0
                or expected_len > MAX_VIEW_IMAGE_BYTES
                or len(img_bytes) != expected_len
                or not _check_image_signature(mime, img_bytes)
            ):
                raise VmCrashedError(
                    "Workspace view helper returned invalid or mismatched image data."
                )

            duration = time.monotonic() - started_at
            _log(
                "view_finished",
                vm=name,
                mime=mime,
                size=len(img_bytes),
                duration_s=f"{duration:.3f}",
            )
            return ViewResult(
                path=out_path,
                orig_width=orig_w,
                orig_height=orig_h,
                width=sent_w,
                height=sent_h,
                mime_type=mime,
                data=img_bytes,
                vm_is_new=vm_is_new,
            )

        return await self._submit_call(session_id, timeout, _exec)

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
