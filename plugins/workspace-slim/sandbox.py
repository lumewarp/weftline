"""Session storage, process lifecycle, and resource limits for workspace-slim."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import fcntl
import hashlib
import json
import math
import os
import posixpath
import re
import secrets
import signal
import stat
import struct
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, TypeVar

from files import _truncate_utf8, sanitize_filename

T = TypeVar("T")

MAX_CODE_BYTES = 100_000
MAX_PATH_BYTES = 4096
MAX_RESULT_JSON_BYTES = 256 * 1024
# The runner cuts value and traceback at 16 KiB, but user code can replace it.
MAX_RESULT_TEXT_BYTES = 16 * 1024
MAX_PROCESS_THREADS = 64
MAX_FILE_BYTES = 256 * 1024 * 1024
# Enough for result.json. A session over its disk limit can only delete files.
MAX_FILE_BYTES_OVER_LIMIT = MAX_RESULT_JSON_BYTES
MAX_VIEW_IMAGE_BYTES = 5 * 1024 * 1024
MAX_VIEW_IMAGE_SIDE = 1568
CHUNK_SIZE = 256 * 1024
_PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")
_SESSION_HASH_RE = re.compile(r"^[0-9a-f]{64}$")


class WorkspaceError(Exception):
    """Base error whose message is safe to show to the model."""


class ExecutionKilledError(WorkspaceError):
    """Base error for executions terminated before completing normally."""

    def __init__(
        self,
        message: str,
        *,
        stdout: str = "",
        stderr: str = "",
        stdout_truncated: bool = False,
        stderr_truncated: bool = False,
        is_new: bool = False,
    ) -> None:
        super().__init__(message)
        self.stdout = stdout
        self.stderr = stderr
        self.stdout_truncated = stdout_truncated
        self.stderr_truncated = stderr_truncated
        self.is_new = is_new


class OutputLimitError(ExecutionKilledError):
    """Raised when combined stdout/stderr exceeds the total byte cap."""


class ExecTimeoutError(ExecutionKilledError):
    """Raised when an execution exceeds its wall-clock timeout."""


class MemoryLimitError(ExecutionKilledError):
    """Raised when process-group resident memory exceeds the configured limit."""


class ThreadLimitError(ExecutionKilledError):
    """Raised when the process group has too many threads."""


class DiskLimitError(ExecutionKilledError):
    """Raised when session disk usage or file count exceeds the configured limit."""


class SessionPreemptedError(ExecutionKilledError):
    """Raised on an older call terminated because a newer call arrived."""


class ProcessCrashedError(ExecutionKilledError):
    """Raised when the execution process exits without a valid result."""


class NoFreeSlotError(WorkspaceError):
    """Raised when all process slots remain busy past the wait deadline."""


class ViewError(WorkspaceError):
    """Raised for actionable image viewing errors reported by the runner."""


class FileOpError(WorkspaceError):
    """Raised for actionable import/export errors."""


class _UntrustedFileError(Exception):
    """Internal error for invalid files found in run_dir."""


class _CancelledInThread(Exception):
    """Internal sentinel when a worker thread observes cancellation."""


def _parse_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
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
        raise ValueError(f"{name} must be a number") from exc
    if not math.isfinite(value) or value <= minimum:
        raise ValueError(f"{name} must be > {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}")
    return value


def decode_utf8_safe(data: bytes | bytearray, *, truncated: bool) -> str:
    """Decode bytes to UTF-8 without splitting a valid multi-byte char at the cap."""
    raw = bytes(data)
    if truncated and raw:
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


def _add_capped(buf: bytearray, data: bytes, cap: int) -> bool:
    """Keep only the first `cap` bytes. Returns whether any bytes were dropped."""
    room = max(0, cap - len(buf))
    if room:
        buf.extend(data[:room])
    return len(data) > room


def session_hash(session_id: str) -> str:
    if not isinstance(session_id, str) or not session_id.strip():
        raise ValueError("session_id must be a non-empty string")
    return hashlib.sha256(session_id.encode("utf-8")).hexdigest()


def _validate_guest_path(path: str, *, allow_empty: bool = False) -> str:
    if not isinstance(path, str):
        raise ValueError("path must be a string")
    if not path and not allow_empty:
        raise ValueError("path must not be empty")
    if "\x00" in path or len(f"{path}.".splitlines()) > 1:
        raise ValueError("path must not contain null or line break characters")
    if len(path.encode("utf-8")) > MAX_PATH_BYTES:
        raise ValueError(f"path is longer than {MAX_PATH_BYTES} bytes")
    return path


def _resolve_work_path(
    path: str, *, allow_root: bool = False
) -> tuple[str, list[str]]:
    """Resolve a guest path under /work. Refuses anything outside /work."""
    if path == "":
        if allow_root:
            return "/work", []
        raise ValueError("path must not be empty")
    raw = path if posixpath.isabs(path) else posixpath.join("/work", path)
    norm = posixpath.normpath(raw)
    if norm != "/work" and not norm.startswith("/work/"):
        raise FileOpError(f"Path must be inside /work: {path}")
    if norm == "/work":
        if allow_root:
            return "/work", []
        raise FileOpError("Path is a directory, not a regular file: /work")
    rel = norm[len("/work/") :]
    parts = rel.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            raise FileOpError(f"Invalid path: {path}")
    return norm, parts


def _parse_image_dimensions(mime_type: str, data: bytes) -> tuple[int, int] | None:
    """Verify signature and extract (width, height) from PNG or JPEG bytes."""
    if mime_type == "image/png":
        if len(data) < 24 or not data.startswith(b"\x89PNG\r\n\x1a\n"):
            return None
        if data[12:16] != b"IHDR":
            return None
        w, h = struct.unpack(">II", data[16:24])
        if w <= 0 or h <= 0:
            return None
        return w, h
    if mime_type == "image/jpeg":
        if len(data) < 4 or not data.startswith(b"\xff\xd8\xff"):
            return None
        i = 2
        n = len(data)
        while i < n:
            while i < n and data[i] != 0xFF:
                i += 1
            while i < n and data[i] == 0xFF:
                i += 1
            if i >= n:
                return None
            marker = data[i]
            i += 1
            if marker in (0xD8, 0xD9, 0x01) or (0xD0 <= marker <= 0xD7):
                if marker == 0xD9:
                    return None
                continue
            if i + 2 > n:
                return None
            seg_len = struct.unpack(">H", data[i : i + 2])[0]
            if seg_len < 2 or i + seg_len > n:
                return None
            if marker in (
                0xC0,
                0xC1,
                0xC2,
                0xC3,
                0xC5,
                0xC6,
                0xC7,
                0xC9,
                0xCA,
                0xCB,
                0xCD,
                0xCE,
                0xCF,
            ):
                if seg_len < 7:
                    return None
                h, w = struct.unpack(">HH", data[i + 3 : i + 7])
                if w <= 0 or h <= 0:
                    return None
                return w, h
            i += seg_len
        return None
    return None


def _format_bytes(n: int) -> str:
    if n >= 1024 * 1024 * 1024 and n % (1024 * 1024 * 1024) == 0:
        return f"{n // (1024 * 1024 * 1024)} GiB"
    if n >= 1024 * 1024 and n % (1024 * 1024) == 0:
        return f"{n // (1024 * 1024)} MiB"
    return f"{n} bytes"


def _log(event: str, **fields: Any) -> None:
    parts = [f"workspace_slim {event}"]
    for key, value in fields.items():
        parts.append(f"{key}={value}")
    print(" ".join(parts), file=sys.stderr, flush=True)


async def _run_uninterruptible(coro: Awaitable[T]) -> T:
    """Finish cleanup even if further cancellations arrive."""
    task = asyncio.ensure_future(coro)
    cancelled = False
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            cancelled = True
    try:
        return task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError


async def _settled(task: asyncio.Task[Any]) -> None:
    await asyncio.wait({task})
    if not task.cancelled():
        task.exception()


@dataclass(frozen=True)
class SandboxConfig:
    data_dir: str = "/data"
    default_timeout_seconds: int = 60
    max_timeout_seconds: int = 300
    max_processes: int = 4
    slot_wait_seconds: float = 30.0
    python_memory_mib: int = 768
    process_memory_mib: int = 1024
    session_max_bytes: int = 1024 * 1024 * 1024
    session_max_files: int = 10_000
    stdout_cap_bytes: int = 32 * 1024
    stderr_cap_bytes: int = 8 * 1024
    total_output_cap_bytes: int = 50 * 1024 * 1024
    file_timeout_seconds: int = 120
    view_timeout_seconds: int = 60
    expire_seconds: float = 604800.0
    reap_interval_seconds: float = 60.0
    monitor_interval_seconds: float = 0.1
    disk_check_interval_seconds: float = 0.25

    @property
    def wasm_pages(self) -> int:
        # 1 WebAssembly page = 64 KiB = 1/16 MiB.
        return self.python_memory_mib * 16

    @classmethod
    def from_env(cls) -> SandboxConfig:
        data_dir = os.environ.get("WORKSPACE_DATA_DIR", "/data").strip() or "/data"
        default_to = _parse_int("WORKSPACE_DEFAULT_TIMEOUT_SECONDS", 60, minimum=1)
        max_to = _parse_int("WORKSPACE_MAX_TIMEOUT_SECONDS", 300, minimum=1)
        if max_to < default_to:
            raise ValueError(
                "WORKSPACE_MAX_TIMEOUT_SECONDS must be >= WORKSPACE_DEFAULT_TIMEOUT_SECONDS"
            )
        max_procs = _parse_int("WORKSPACE_MAX_PROCESSES", 4, minimum=1)
        slot_wait = _parse_float("WORKSPACE_SLOT_WAIT_SECONDS", 30.0)
        py_mem = _parse_int("WORKSPACE_PYTHON_MEMORY_MIB", 768, minimum=64)
        proc_mem = _parse_int("WORKSPACE_PROCESS_MEMORY_MIB", 1024, minimum=64)
        max_bytes = _parse_int(
            "WORKSPACE_SESSION_MAX_BYTES", 1024 * 1024 * 1024, minimum=1
        )
        max_files = _parse_int("WORKSPACE_SESSION_MAX_FILES", 10_000, minimum=1)
        stdout_cap = _parse_int("WORKSPACE_STDOUT_CAP_BYTES", 32 * 1024, minimum=1)
        stderr_cap = _parse_int("WORKSPACE_STDERR_CAP_BYTES", 8 * 1024, minimum=1)
        total_cap = _parse_int(
            "WORKSPACE_TOTAL_OUTPUT_CAP_BYTES", 50 * 1024 * 1024, minimum=1
        )
        if total_cap < stdout_cap + stderr_cap:
            raise ValueError(
                "WORKSPACE_TOTAL_OUTPUT_CAP_BYTES must be >= stdout + stderr caps"
            )
        file_to = _parse_int("WORKSPACE_FILE_TIMEOUT_SECONDS", 120, minimum=1)
        view_to = _parse_int("WORKSPACE_VIEW_TIMEOUT_SECONDS", 60, minimum=1)
        expire_s = _parse_float("WORKSPACE_EXPIRE_SECONDS", 604800.0)
        default_reap = max(0.05, min(60.0, expire_s / 4.0))
        reap_s = _parse_float("WORKSPACE_REAP_INTERVAL_SECONDS", default_reap)
        return cls(
            data_dir=data_dir,
            default_timeout_seconds=default_to,
            max_timeout_seconds=max_to,
            max_processes=max_procs,
            slot_wait_seconds=slot_wait,
            python_memory_mib=py_mem,
            process_memory_mib=proc_mem,
            session_max_bytes=max_bytes,
            session_max_files=max_files,
            stdout_cap_bytes=stdout_cap,
            stderr_cap_bytes=stderr_cap,
            total_output_cap_bytes=total_cap,
            file_timeout_seconds=file_to,
            view_timeout_seconds=view_to,
            expire_seconds=expire_s,
            reap_interval_seconds=reap_s,
        )


@dataclass(frozen=True)
class RunResult:
    ok: bool
    value: str | None
    error: str | None
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    is_new: bool


@dataclass(frozen=True)
class ImportResult:
    path: str
    size: int
    replaced: bool
    is_new: bool


@dataclass(frozen=True)
class ExportResult:
    path: str
    file_id: str
    name: str
    size: int


@dataclass(frozen=True)
class ViewResult:
    path: str
    orig_width: int
    orig_height: int
    width: int
    height: int
    mime_type: str
    data: bytes


@dataclass
class _OutputCapture:
    stdout_buf: bytearray = field(default_factory=bytearray)
    stderr_buf: bytearray = field(default_factory=bytearray)
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    total_bytes: int = 0
    is_new: bool = False

    def kwargs(self) -> dict[str, Any]:
        return {
            "stdout": decode_utf8_safe(self.stdout_buf, truncated=self.stdout_truncated),
            "stderr": decode_utf8_safe(self.stderr_buf, truncated=self.stderr_truncated),
            "stdout_truncated": self.stdout_truncated,
            "stderr_truncated": self.stderr_truncated,
            "is_new": self.is_new,
        }


@dataclass
class _Call:
    task: asyncio.Task[Any] = field(init=False)
    preempted: bool = False
    over_limit: bool = False
    capture: _OutputCapture = field(default_factory=_OutputCapture)


@dataclass
class _SessionState:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    refcount: int = 0
    latest_call: _Call | None = None


class _SlotPool:
    """Bounded async slot pool with synchronous, non-cancellable release."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._in_use = 0
        self._waiters: deque[asyncio.Future[None]] = deque()

    @property
    def in_use(self) -> int:
        return self._in_use

    async def acquire(self, timeout: float) -> None:
        if self._in_use < self._limit:
            self._in_use += 1
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._waiters.append(fut)
        try:
            await asyncio.wait_for(asyncio.shield(fut), timeout=timeout)
        except asyncio.TimeoutError:
            if fut.done() and not fut.cancelled():
                self.release()
            else:
                fut.cancel()
                with contextlib.suppress(ValueError):
                    self._waiters.remove(fut)
            raise NoFreeSlotError(
                f"All {self._limit} workspace execution slots are busy; "
                "please retry shortly."
            ) from None
        except BaseException:
            if fut.done() and not fut.cancelled():
                self.release()
            else:
                fut.cancel()
                with contextlib.suppress(ValueError):
                    self._waiters.remove(fut)
            raise

    def release(self) -> None:
        while self._waiters:
            fut = self._waiters.popleft()
            if not fut.done():
                fut.set_result(None)
                return
        self._in_use = max(0, self._in_use - 1)


def _scan_group(pgid: int) -> tuple[int, int, list[int]]:
    """Return resident bytes, threads and pids of the process group `pgid`."""
    rss = 0
    threads = 0
    pids: list[int] = []
    try:
        names = [name for name in os.listdir("/proc") if name.isdigit()]
    except OSError:
        return 0, 0, []
    for name in names:
        try:
            with open(f"/proc/{name}/stat", "rb") as fh:
                fields = fh.read().rpartition(b")")[2].split()
            if int(fields[2]) == pgid:
                threads += int(fields[17])
                rss += int(fields[21]) * _PAGE_SIZE
                pids.append(int(name))
        except (OSError, ValueError, IndexError):
            continue
    return rss, threads, pids


def _scan_deleted_files(pids: list[int]) -> int:
    """Sum the size of files that are deleted but still open in `pids`."""
    sizes: dict[tuple[int, int], int] = {}
    for pid in pids:
        try:
            fds = os.listdir(f"/proc/{pid}/fd")
        except OSError:
            continue
        for fd in fds:
            try:
                st = os.stat(f"/proc/{pid}/fd/{fd}")
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode) and st.st_nlink == 0:
                sizes[(st.st_dev, st.st_ino)] = st.st_size
    return sum(sizes.values())


def _clean_text(text: str) -> str:
    """Make text from the sandbox safe to encode, and short."""
    text = text.encode("utf-8", "replace").decode("utf-8")
    short = _truncate_utf8(text, MAX_RESULT_TEXT_BYTES)
    return text if short == text else f"{short}\n... (truncated)"


def _open_scan_dir(path: str) -> int:
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        return os.open(path, flags)
    except PermissionError:
        # User code may take its own rights away, which would hide the files.
        os.chmod(path, 0o700)
        return os.open(path, flags)


def _scan_dir_usage(
    root: Path,
    *,
    byte_limit: int | None = None,
    file_limit: int | None = None,
    max_entries_to_visit: int | None = None,
    max_seconds: float | None = None,
    stop_event: threading.Event | None = None,
) -> tuple[int, int, bool]:
    """Iteratively scan `root` without following symlinks.

    Returns (total_bytes, total_entries, limit_exceeded).
    Tolerates files/directories that vanish during the scan.
    """
    total_bytes = 0
    total_entries = 0
    visited = 0
    deadline = (time.monotonic() + max_seconds) if max_seconds is not None else None
    stack: list[str] = [str(root)]

    while stack:
        if stop_event is not None and stop_event.is_set():
            return total_bytes, total_entries, False
        if deadline is not None and time.monotonic() >= deadline:
            return total_bytes, total_entries, False
        cur = stack.pop()
        try:
            dir_fd = _open_scan_dir(cur)
        except OSError as exc:
            if exc.errno == errno.ENAMETOOLONG:
                # Only made on purpose, by moving deep folders into each other.
                return total_bytes, total_entries, True
            continue
        try:
            with os.scandir(dir_fd) as it:
                for entry in it:
                    if stop_event is not None and stop_event.is_set():
                        return total_bytes, total_entries, False
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    total_entries += 1
                    visited += 1
                    mode = st.st_mode
                    if stat.S_ISREG(mode):
                        total_bytes += st.st_size
                    elif stat.S_ISDIR(mode):
                        stack.append(os.path.join(cur, entry.name))
                    if byte_limit is not None and total_bytes > byte_limit:
                        return total_bytes, total_entries, True
                    if file_limit is not None and total_entries > file_limit:
                        return total_bytes, total_entries, True
                    if (
                        max_entries_to_visit is not None
                        and visited >= max_entries_to_visit
                    ):
                        return total_bytes, total_entries, False
                    if (
                        deadline is not None
                        and (visited & 0xFF) == 0
                        and time.monotonic() >= deadline
                    ):
                        return total_bytes, total_entries, False
        except OSError:
            continue
        finally:
            os.close(dir_fd)

    return total_bytes, total_entries, False


def _read_untrusted_file(dir_path: Path, filename: str, max_bytes: int) -> bytes:
    """Open a regular file inside `dir_path` without following symlinks or blocking."""
    try:
        dir_fd = os.open(dir_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise _UntrustedFileError("run directory unavailable") from exc
    try:
        try:
            fd = os.open(
                filename,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=dir_fd,
            )
        except FileNotFoundError as exc:
            raise _UntrustedFileError("missing") from exc
        except OSError as exc:
            raise _UntrustedFileError(f"cannot open ({exc.errno})") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise _UntrustedFileError("not a regular file")
            if st.st_size > max_bytes:
                raise _UntrustedFileError("too large")
            buf = bytearray()
            while True:
                want = min(65536, max_bytes - len(buf) + 1)
                chunk = os.read(fd, want)
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > max_bytes:
                    raise _UntrustedFileError("too large")
            return bytes(buf)
        finally:
            os.close(fd)
    finally:
        os.close(dir_fd)


def _walk_dir_fd(
    work_dir: Path,
    dir_parts: list[str],
    *,
    create: bool,
    guest_path: str,
) -> int:
    """Walk `dir_parts` under `work_dir` using dir_fd and O_NOFOLLOW at every level."""
    try:
        cur_fd = os.open(work_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError as exc:
        raise FileOpError(f"File not found: {guest_path}") from exc
    except OSError as exc:
        raise FileOpError(
            f"Cannot open /work: {exc.strerror or 'I/O error'}"
        ) from exc

    try:
        for part in dir_parts:
            try:
                next_fd = os.open(
                    part,
                    os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                    dir_fd=cur_fd,
                )
            except FileNotFoundError:
                if not create:
                    raise FileOpError(f"File not found: {guest_path}") from None
                try:
                    os.mkdir(part, 0o700, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                except OSError as exc:
                    raise FileOpError(
                        f"Cannot create directory for {guest_path}: "
                        f"{exc.strerror or 'I/O error'}"
                    ) from exc
                try:
                    next_fd = os.open(
                        part,
                        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                        dir_fd=cur_fd,
                    )
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        raise FileOpError(
                            f"Refusing to follow symbolic link in path: {guest_path}"
                        ) from exc
                    raise FileOpError(
                        f"Cannot open directory for {guest_path}: "
                        f"{exc.strerror or 'I/O error'}"
                    ) from exc
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise FileOpError(
                        f"Refusing to follow symbolic link in path: {guest_path}"
                    ) from exc
                if exc.errno == errno.ENOTDIR:
                    try:
                        st = os.lstat(part, dir_fd=cur_fd)
                        if stat.S_ISLNK(st.st_mode):
                            raise FileOpError(
                                f"Refusing to follow symbolic link in path: {guest_path}"
                            ) from exc
                    except OSError:
                        pass
                    raise FileOpError(
                        f"Path component is not a directory: {guest_path}"
                    ) from exc
                raise FileOpError(
                    f"Cannot access {guest_path}: {exc.strerror or 'I/O error'}"
                ) from exc
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _check_regular_mode(mode: int, guest_path: str) -> None:
    if stat.S_ISLNK(mode):
        raise FileOpError(f"Refusing to follow symbolic link: {guest_path}")
    if stat.S_ISDIR(mode):
        raise FileOpError(f"Path is a directory, not a regular file: {guest_path}")
    if stat.S_ISFIFO(mode):
        raise FileOpError(f"Path is a FIFO (named pipe), not a regular file: {guest_path}")
    if stat.S_ISCHR(mode) or stat.S_ISBLK(mode):
        raise FileOpError(f"Path is a device, not a regular file: {guest_path}")
    if stat.S_ISSOCK(mode):
        raise FileOpError(f"Path is a socket, not a regular file: {guest_path}")
    if not stat.S_ISREG(mode):
        raise FileOpError(f"Path is not a regular file: {guest_path}")


class _ManagedProcess:
    """Process-group handle that prevents PID reuse by controlling reap order.

    The leader is never reaped until `kill_group()` has been sent, and once
    reaped (`self._reaped = True`), `kill_group()` is permanently a no-op.
    """

    def __init__(
        self,
        proc: subprocess.Popen[bytes],
        *,
        loop: asyncio.AbstractEventLoop,
        capture: _OutputCapture,
        stdout_cap: int,
        stderr_cap: int,
        total_cap: int,
        payload: bytes,
    ) -> None:
        self._proc = proc
        self._pid = proc.pid
        self._loop = loop
        self._capture = capture
        self._stdout_cap = stdout_cap
        self._stderr_cap = stderr_cap
        self._total_cap = total_cap
        self._payload = memoryview(payload)
        self._stdin_offset = 0
        self._reaped = False
        self._returncode: int | None = None
        self._closed_fds = False

        self.exited = asyncio.Event()
        self.stdout_eof = asyncio.Event()
        self.stderr_eof = asyncio.Event()
        self.output_limit_exceeded = asyncio.Event()

        self._pidfd: int | None = None
        self._stdin_registered = False
        self._stdout_registered = False
        self._stderr_registered = False
        self._pidfd_registered = False

        # Without a pidfd the end of the process would go unnoticed.
        try:
            self._pidfd = os.pidfd_open(self._pid, 0)
        except OSError:
            self.kill_group()
            proc.communicate()
            raise
        self._loop.add_reader(self._pidfd, self._on_pidfd_ready)
        self._pidfd_registered = True

        assert proc.stdout is not None and proc.stderr is not None and proc.stdin is not None
        os.set_blocking(proc.stdout.fileno(), False)
        os.set_blocking(proc.stderr.fileno(), False)
        os.set_blocking(proc.stdin.fileno(), False)

        self._loop.add_reader(proc.stdout.fileno(), self._on_pipe_readable, True)
        self._stdout_registered = True
        self._loop.add_reader(proc.stderr.fileno(), self._on_pipe_readable, False)
        self._stderr_registered = True

        if len(self._payload) == 0:
            self._close_stdin()
        else:
            self._loop.add_writer(proc.stdin.fileno(), self._on_stdin_writable)
            self._stdin_registered = True

    @property
    def pid(self) -> int:
        return self._pid

    @property
    def reaped(self) -> bool:
        return self._reaped

    @property
    def returncode(self) -> int | None:
        return self._returncode

    def _on_pidfd_ready(self) -> None:
        if self._pidfd is not None and self._pidfd_registered:
            self._loop.remove_reader(self._pidfd)
            self._pidfd_registered = False
        self.exited.set()

    def _close_stdin(self) -> None:
        stdin = self._proc.stdin
        if stdin is None:
            return
        if self._stdin_registered:
            with contextlib.suppress(Exception):
                self._loop.remove_writer(stdin.fileno())
            self._stdin_registered = False
        with contextlib.suppress(OSError):
            stdin.close()
        self._proc.stdin = None

    def _on_stdin_writable(self) -> None:
        stdin = self._proc.stdin
        if stdin is None:
            return
        try:
            while self._stdin_offset < len(self._payload):
                written = os.write(stdin.fileno(), self._payload[self._stdin_offset :])
                if written == 0:
                    break
                self._stdin_offset += written
            if self._stdin_offset >= len(self._payload):
                self._close_stdin()
        except BlockingIOError:
            return
        except OSError:
            self._close_stdin()

    def _on_pipe_readable(self, is_stdout: bool) -> None:
        pipe = self._proc.stdout if is_stdout else self._proc.stderr
        if pipe is None:
            return
        fd = pipe.fileno()
        while True:
            try:
                chunk = os.read(fd, 65536)
            except BlockingIOError:
                return
            except OSError:
                chunk = b""
            if not chunk:
                self._stop_pipe_reader(is_stdout)
                return
            self._capture.total_bytes += len(chunk)
            if is_stdout:
                if _add_capped(self._capture.stdout_buf, chunk, self._stdout_cap):
                    self._capture.stdout_truncated = True
            else:
                if _add_capped(self._capture.stderr_buf, chunk, self._stderr_cap):
                    self._capture.stderr_truncated = True
            if self._capture.total_bytes > self._total_cap:
                self.output_limit_exceeded.set()
                self.kill_group()
                return

    def _stop_pipe_reader(self, is_stdout: bool) -> None:
        pipe = self._proc.stdout if is_stdout else self._proc.stderr
        if is_stdout:
            if self._stdout_registered and pipe is not None:
                with contextlib.suppress(Exception):
                    self._loop.remove_reader(pipe.fileno())
            self._stdout_registered = False
            self.stdout_eof.set()
        else:
            if self._stderr_registered and pipe is not None:
                with contextlib.suppress(Exception):
                    self._loop.remove_reader(pipe.fileno())
            self._stderr_registered = False
            self.stderr_eof.set()

    def kill_group(self) -> None:
        """SIGKILL the entire process group if the leader has not yet been reaped."""
        if self._reaped:
            return
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(self._pid, signal.SIGKILL)

    def _drain_pipes_nonblocking(self) -> None:
        for is_stdout in (True, False):
            pipe = self._proc.stdout if is_stdout else self._proc.stderr
            if pipe is None:
                continue
            fd = pipe.fileno()
            while True:
                try:
                    chunk = os.read(fd, 65536)
                except BlockingIOError:
                    break
                except OSError:
                    self._stop_pipe_reader(is_stdout)
                    break
                if not chunk:
                    self._stop_pipe_reader(is_stdout)
                    break
                self._capture.total_bytes += len(chunk)
                if is_stdout:
                    if _add_capped(self._capture.stdout_buf, chunk, self._stdout_cap):
                        self._capture.stdout_truncated = True
                else:
                    if _add_capped(self._capture.stderr_buf, chunk, self._stderr_cap):
                        self._capture.stderr_truncated = True
                if self._capture.total_bytes > self._total_cap:
                    self.output_limit_exceeded.set()
                    break

    async def terminate_and_reap(self) -> int:
        """Kill the whole process group, drain remaining pipe data, and reap leader."""
        self.kill_group()
        self._close_stdin()

        if not self._reaped:
            rc = self._proc.poll()
            if rc is None:
                rc = await asyncio.to_thread(self._proc.wait)
            self._returncode = rc
            self._reaped = True

        # After killpg(SIGKILL), any grandchild holding pipes is dead; drain briefly.
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(
                asyncio.gather(self.stdout_eof.wait(), self.stderr_eof.wait()),
                timeout=0.25,
            )
        self._drain_pipes_nonblocking()
        self.close_fds()
        assert self._returncode is not None
        return self._returncode

    def close_fds(self) -> None:
        if self._closed_fds:
            return
        self._closed_fds = True
        self._close_stdin()
        self._stop_pipe_reader(True)
        self._stop_pipe_reader(False)
        if self._pidfd is not None:
            if self._pidfd_registered:
                with contextlib.suppress(Exception):
                    self._loop.remove_reader(self._pidfd)
                self._pidfd_registered = False
            with contextlib.suppress(OSError):
                os.close(self._pidfd)
            self._pidfd = None
        for pipe in (self._proc.stdout, self._proc.stderr):
            if pipe is not None:
                with contextlib.suppress(OSError):
                    pipe.close()
        self._proc.stdout = None
        self._proc.stderr = None


class SandboxManager:
    """Manages session folders, process execution, limits, and file transfers."""

    def __init__(
        self,
        config: SandboxConfig,
        *,
        build_command: Callable[..., list[str]] | None = None,
        build_env: Callable[[], dict[str, str]] | None = None,
        check_jail: Callable[[], None] | None = None,
        on_phase: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self.config = config
        self._build_command = build_command
        self._build_env = build_env
        self._check_jail = check_jail
        self._on_phase = on_phase

        self._data_dir = Path(config.data_dir)
        self._sessions_dir = self._data_dir / "sessions"
        self._runs_dir = self._data_dir / "runs"
        self._lock_path = self._data_dir / ".server.lock"
        self._lock_fd: int | None = None

        self._slots = _SlotPool(config.max_processes)
        self._sessions: dict[str, _SessionState] = {}
        self._reaper_task: asyncio.Task[None] | None = None
        self._started = False
        self._closed = False

    async def _phase(self, name: str) -> None:
        if self._on_phase is not None:
            await self._on_phase(name)

    def _resolve_launch(
        self,
    ) -> tuple[Callable[..., list[str]], Callable[[], dict[str, str]]]:
        build_cmd = self._build_command
        build_env = self._build_env
        if build_cmd is None or build_env is None:
            import launch  # type: ignore[import-not-found]

            if build_cmd is None:
                build_cmd = launch.build_command
            if build_env is None:
                build_env = launch.build_env
        return build_cmd, build_env

    def _session_dir(self, sid_hash: str) -> Path:
        return self._sessions_dir / sid_hash

    def _work_dir(self, sid_hash: str) -> Path:
        return self._sessions_dir / sid_hash / "work"

    def _last_used_path(self, sid_hash: str) -> Path:
        return self._sessions_dir / sid_hash / "last_used"

    def _get_session(self, sid_hash: str) -> _SessionState:
        state = self._sessions.get(sid_hash)
        if state is None:
            state = _SessionState()
            self._sessions[sid_hash] = state
        return state

    def _prune_session(self, sid_hash: str) -> None:
        state = self._sessions.get(sid_hash)
        if (
            state is not None
            and state.refcount == 0
            and state.latest_call is None
            and not state.lock.locked()
        ):
            self._sessions.pop(sid_hash, None)

    def _ensure_session_dir_sync(self, sid_hash: str) -> tuple[Path, bool]:
        sdir = self._session_dir(sid_hash)
        wdir = self._work_dir(sid_hash)
        is_new = not wdir.exists()
        sdir.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(sdir, 0o700)
        wdir.mkdir(mode=0o700, exist_ok=True)
        os.chmod(wdir, 0o700)
        self._touch_last_used_sync(sid_hash)
        return wdir, is_new

    def _touch_last_used_sync(self, sid_hash: str) -> None:
        marker = self._last_used_path(sid_hash)
        fd = os.open(marker, os.O_WRONLY | os.O_CREAT, 0o600)
        os.close(fd)
        os.utime(marker, None)

    def _get_last_used_sync(self, sid_hash: str) -> float | None:
        try:
            return self._last_used_path(sid_hash).stat().st_mtime
        except FileNotFoundError:
            return None

    def _create_run_dir_sync(self) -> Path:
        self._runs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        run_dir = self._runs_dir / f"run-{secrets.token_hex(12)}"
        os.mkdir(run_dir, 0o700)
        return run_dir

    @staticmethod
    def _remove_tree_sync(path: Path) -> None:
        """Remove a tree without following links, whatever its depth and modes.

        Folders below the first level are moved up before they are emptied, so no
        path gets too long and nothing recurses.
        """
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        try:
            if not stat.S_ISDIR(os.lstat(path).st_mode):
                os.unlink(path)
                return
            os.chmod(path, 0o700)
            root_fd = os.open(path, flags)
        except FileNotFoundError:
            return

        def empty(dir_fd: int) -> list[str]:
            """Delete the files of a folder and return its subfolders."""
            folders: list[str] = []
            with os.scandir(dir_fd) as it:
                entries = [(e.name, e.is_dir(follow_symlinks=False)) for e in it]
            for name, is_dir in entries:
                if is_dir:
                    # Moving a folder needs the right to write in it.
                    os.chmod(name, 0o700, dir_fd=dir_fd)
                    folders.append(name)
                else:
                    os.unlink(name, dir_fd=dir_fd)
            return folders

        try:
            pending = empty(root_fd)
            while pending:
                name = pending.pop()
                dir_fd = os.open(name, flags, dir_fd=root_fd)
                try:
                    for sub in empty(dir_fd):
                        moved = f".rm-{secrets.token_hex(12)}"
                        os.rename(sub, moved, src_dir_fd=dir_fd, dst_dir_fd=root_fd)
                        pending.append(moved)
                finally:
                    os.close(dir_fd)
                os.rmdir(name, dir_fd=root_fd)
        finally:
            os.close(root_fd)
        os.rmdir(path)

    def _scrub_message(
        self, msg: str, *, work_dir: Path | None = None, run_dir: Path | None = None, sid_hash: str | None = None
    ) -> str:
        out = msg
        if work_dir is not None:
            out = out.replace(str(work_dir), "/work")
        if run_dir is not None:
            out = out.replace(str(run_dir), "[run]")
        out = out.replace(str(self._data_dir), "[data]")
        if sid_hash:
            out = out.replace(sid_hash, "[session]")
        return out

    async def start(self) -> None:
        if self._started:
            return
        if self._check_jail is not None:
            await asyncio.to_thread(self._check_jail)
        elif self._build_command is None:
            import launch  # type: ignore[import-not-found]

            await asyncio.to_thread(launch.check_jail)

        self._data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(self._data_dir, 0o700)

        fd = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                raise RuntimeError(
                    "Another workspace-slim server is already using this data directory."
                ) from exc
            raise
        self._lock_fd = fd

        try:
            self._sessions_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            with contextlib.suppress(OSError):
                os.chmod(self._sessions_dir, 0o700)
            self._runs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            with contextlib.suppress(OSError):
                os.chmod(self._runs_dir, 0o700)

            await asyncio.to_thread(self._cleanup_stale_runs_sync)
            await self._expire_once()
            self._closed = False
            self._started = True
            self._reaper_task = asyncio.create_task(self._reaper_loop())
        except BaseException:
            self._release_server_lock()
            raise

    def _cleanup_stale_runs_sync(self) -> None:
        if not self._runs_dir.exists():
            return
        for entry in list(self._runs_dir.iterdir()):
            if entry.is_symlink() or entry.is_file():
                with contextlib.suppress(OSError):
                    entry.unlink()
            else:
                with contextlib.suppress(OSError):
                    self._remove_tree_sync(entry)

    def _release_server_lock(self) -> None:
        if self._lock_fd is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            with contextlib.suppress(OSError):
                os.close(self._lock_fd)
            self._lock_fd = None

    async def close(self) -> None:
        self._closed = True
        if self._reaper_task is not None:
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reaper_task
            self._reaper_task = None

        await asyncio.gather(
            *(self._close_session(sid_hash) for sid_hash in list(self._sessions))
        )
        self._release_server_lock()
        self._started = False

    async def _close_session(self, sid_hash: str) -> None:
        state = self._sessions.get(sid_hash)
        if state is None:
            return
        if state.latest_call is not None:
            state.latest_call.task.cancel()
        async with state.lock:
            pass
        self._prune_session(sid_hash)

    async def _reaper_loop(self) -> None:
        while not self._closed:
            await asyncio.sleep(self.config.reap_interval_seconds)
            if self._closed:
                break
            try:
                await self._expire_once()
            except Exception as exc:
                _log("reaper_failed", error=type(exc).__name__)

    async def _expire_once(self) -> None:
        if not self._sessions_dir.exists():
            return
        try:
            names = [
                entry.name
                for entry in await asyncio.to_thread(list, self._sessions_dir.iterdir())
                if entry.is_dir() and _SESSION_HASH_RE.match(entry.name)
            ]
        except OSError:
            return

        now_wall = time.time()
        for sid_hash in names:
            if self._closed:
                return
            last_wall = await asyncio.to_thread(self._get_last_used_sync, sid_hash)
            if last_wall is None:
                with contextlib.suppress(OSError):
                    await asyncio.to_thread(self._touch_last_used_sync, sid_hash)
                continue
            if now_wall - last_wall < self.config.expire_seconds:
                continue

            state = self._get_session(sid_hash)
            if state.refcount > 0 or state.lock.locked():
                self._prune_session(sid_hash)
                continue

            await self._phase("expiring_before_lock")
            async with state.lock:
                await self._phase("expiring_locked")
                if state.refcount > 0 or self._closed:
                    continue
                latest_wall = await asyncio.to_thread(
                    self._get_last_used_sync, sid_hash
                )
                if (
                    latest_wall is None
                    or time.time() - latest_wall < self.config.expire_seconds
                ):
                    continue
                if state.refcount > 0:
                    continue
                sdir = self._session_dir(sid_hash)
                if sdir.exists():
                    # Atomic rename out of sessions/ before recursive delete.
                    staging = self._runs_dir / f".expiring-{sid_hash[:12]}-{secrets.token_hex(6)}"
                    try:
                        await asyncio.to_thread(os.rename, sdir, staging)
                    except OSError:
                        continue
                    try:
                        await _run_uninterruptible(
                            asyncio.to_thread(self._remove_tree_sync, staging)
                        )
                    except OSError as exc:
                        # The next start of the server tries again.
                        _log("session_remove_failed", error=type(exc).__name__)
                        continue
                    _log("session_expired")
            self._prune_session(sid_hash)

    async def _submit_call(
        self,
        session_id: str,
        fn: Callable[[str, _Call], Awaitable[T]],
    ) -> T:
        if self._closed:
            raise WorkspaceError("The workspace server is shutting down.")
        sid_hash = session_hash(session_id)

        state = self._get_session(sid_hash)
        state.refcount += 1
        older = state.latest_call
        call = _Call()
        state.latest_call = call
        if older is not None:
            older.preempted = True
            older.task.cancel()

        async def _locked() -> T:
            await self._phase("waiting_lock")
            async with state.lock:
                return await fn(sid_hash, call)

        call.task = asyncio.create_task(_locked())
        try:
            return await asyncio.shield(call.task)
        except asyncio.CancelledError:
            call.task.cancel()
            await _run_uninterruptible(_settled(call.task))
            if asyncio.current_task().cancelling():  # type: ignore[union-attr]
                raise
            if call.preempted:
                raise SessionPreemptedError(
                    "Execution was terminated because a newer call arrived for this session.",
                    **call.capture.kwargs(),
                ) from None
            raise ExecutionKilledError(
                "The workspace server is shutting down.",
                **call.capture.kwargs(),
            ) from None
        finally:
            if state.latest_call is call:
                state.latest_call = None
            state.refcount -= 1
            self._prune_session(sid_hash)

    async def _execute_process(
        self,
        sid_hash: str,
        call: _Call,
        request_builder: Callable[[Path, Path], dict[str, Any]],
        timeout_seconds: int,
    ) -> tuple[int, Path, Path, _OutputCapture, Callable[[], Awaitable[None]]]:
        """Acquire slot, run process with monitoring, return (rc, work_dir, run_dir, capture, cleanup)."""
        work_dir, is_new = await asyncio.to_thread(
            self._ensure_session_dir_sync, sid_hash
        )
        call.capture.is_new = is_new

        await self._phase("waiting_slot")
        await self._slots.acquire(self.config.slot_wait_seconds)
        slot_held = True
        run_dir: Path | None = None
        mproc: _ManagedProcess | None = None
        stop_monitor = threading.Event()
        monitor_task: asyncio.Task[None] | None = None
        cleaned_up = False

        async def _cleanup() -> None:
            nonlocal cleaned_up, slot_held
            if cleaned_up:
                return
            cleaned_up = True
            await self._phase("cleaning_up")
            stop_monitor.set()
            if monitor_task is not None:
                monitor_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await monitor_task
            if mproc is not None:
                await mproc.terminate_and_reap()
            if run_dir is not None:
                with contextlib.suppress(OSError):
                    await asyncio.to_thread(self._remove_tree_sync, run_dir)
            if slot_held:
                slot_held = False
                self._slots.release()

        try:
            # Measure initial work_dir size/files so an over-limit session can still delete files.
            start_bytes, start_files, _ = await asyncio.to_thread(
                _scan_dir_usage,
                work_dir,
                stop_event=stop_monitor,
            )
            # Not in a thread: a cancelled call would lose the name of the folder.
            run_dir = self._create_run_dir_sync()
            req = request_builder(work_dir, run_dir)
            payload = (json.dumps(req) + "\n").encode("utf-8")

            build_cmd, build_env = self._resolve_launch()
            call.over_limit = start_bytes > self.config.session_max_bytes
            # Each kill comes a little late. Without the small file size, a session
            # over its limit would grow by that much with every call.
            cmd = build_cmd(
                work_dir,
                run_dir,
                wasm_pages=self.config.wasm_pages,
                fsize_bytes=(
                    MAX_FILE_BYTES_OVER_LIMIT
                    if call.over_limit and req["op"] == "run"
                    else MAX_FILE_BYTES
                ),
            )
            env = build_env()

            await self._phase("starting_exec")
            loop = asyncio.get_running_loop()
            proc = subprocess.Popen(
                cmd,
                cwd=str(work_dir),
                env=env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
                close_fds=True,
            )
            mproc = _ManagedProcess(
                proc,
                loop=loop,
                capture=call.capture,
                stdout_cap=self.config.stdout_cap_bytes,
                stderr_cap=self.config.stderr_cap_bytes,
                total_cap=self.config.total_output_cap_bytes,
                payload=payload,
            )

            kill_exc: ExecutionKilledError | None = None
            mem_limit_bytes = self.config.process_memory_mib * 1024 * 1024
            bytes_already_over = start_bytes > self.config.session_max_bytes
            files_already_over = start_files > self.config.session_max_files

            async def _monitor() -> None:
                nonlocal kill_exc
                assert mproc is not None and run_dir is not None
                next_disk_check = time.monotonic() + self.config.disk_check_interval_seconds
                while not mproc.exited.is_set() and not stop_monitor.is_set():
                    await asyncio.sleep(self.config.monitor_interval_seconds)
                    if mproc.exited.is_set() or stop_monitor.is_set():
                        break
                    rss, threads, pids = await asyncio.to_thread(_scan_group, mproc.pid)
                    if rss > mem_limit_bytes:
                        mproc.kill_group()
                        kill_exc = MemoryLimitError(
                            f"Execution was terminated because process memory exceeded "
                            f"the {self.config.process_memory_mib} MiB limit.",
                        )
                        return

                    if threads > MAX_PROCESS_THREADS:
                        mproc.kill_group()
                        kill_exc = ThreadLimitError(
                            f"Execution was terminated because it used more than "
                            f"{MAX_PROCESS_THREADS} threads.",
                        )
                        return

                    now = time.monotonic()
                    if now >= next_disk_check:
                        next_disk_check = now + self.config.disk_check_interval_seconds
                        w_byte_lim = (
                            start_bytes
                            if bytes_already_over
                            else self.config.session_max_bytes
                        )
                        w_file_lim = (
                            start_files
                            if files_already_over
                            else self.config.session_max_files
                        )
                        w_bytes, w_files, w_over = await asyncio.to_thread(
                            _scan_dir_usage,
                            work_dir,
                            byte_limit=w_byte_lim,
                            file_limit=w_file_lim,
                            max_seconds=0.2,
                            stop_event=stop_monitor,
                        )
                        if stop_monitor.is_set():
                            return
                        if w_over:
                            mproc.kill_group()
                            if w_bytes > w_byte_lim:
                                kill_exc = DiskLimitError(
                                    f"Execution was terminated because workspace disk usage "
                                    f"exceeded the {_format_bytes(self.config.session_max_bytes)} "
                                    f"limit. Existing files in /work were kept; delete unneeded "
                                    f"files before continuing."
                                )
                            else:
                                kill_exc = DiskLimitError(
                                    f"Execution was terminated because workspace file count "
                                    f"exceeded the {self.config.session_max_files} file limit. "
                                    f"Existing files in /work were kept; delete unneeded files "
                                    f"before continuing."
                                )
                            return

                        r_byte_lim = (
                            self.config.session_max_bytes
                            if bytes_already_over
                            else max(0, self.config.session_max_bytes - w_bytes)
                        )
                        r_file_lim = (
                            self.config.session_max_files
                            if files_already_over
                            else max(0, self.config.session_max_files - w_files)
                        )
                        r_bytes, r_files, r_over = await asyncio.to_thread(
                            _scan_dir_usage,
                            run_dir,
                            byte_limit=r_byte_lim,
                            file_limit=r_file_lim,
                            max_seconds=0.2,
                            stop_event=stop_monitor,
                        )
                        if not r_over:
                            r_bytes += await asyncio.to_thread(_scan_deleted_files, pids)
                            r_over = r_bytes > r_byte_lim
                        if stop_monitor.is_set():
                            return
                        if r_over:
                            mproc.kill_group()
                            if r_bytes > r_byte_lim:
                                kill_exc = DiskLimitError(
                                    f"Execution was terminated because workspace disk usage "
                                    f"exceeded the {_format_bytes(self.config.session_max_bytes)} "
                                    f"limit. Existing files in /work were kept; delete unneeded "
                                    f"files before continuing."
                                )
                            else:
                                kill_exc = DiskLimitError(
                                    f"Execution was terminated because workspace file count "
                                    f"exceeded the {self.config.session_max_files} file limit. "
                                    f"Existing files in /work were kept; delete unneeded files "
                                    f"before continuing."
                                )
                            return

            monitor_task = asyncio.create_task(_monitor())
            await self._phase("running_exec")

            # Wait for leader exit, output limit, monitor kill, or timeout.
            exit_waiter = asyncio.create_task(mproc.exited.wait())
            out_waiter = asyncio.create_task(mproc.output_limit_exceeded.wait())
            timed_out = False
            try:
                done, pending = await asyncio.wait(
                    {exit_waiter, out_waiter, monitor_task},
                    timeout=timeout_seconds,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    timed_out = True
            finally:
                for w in (exit_waiter, out_waiter):
                    if not w.done():
                        w.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await w

            stop_monitor.set()
            if monitor_task is not None and not monitor_task.done():
                monitor_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await monitor_task

            # Always kill process group and reap leader before inspecting result files.
            rc = await _run_uninterruptible(mproc.terminate_and_reap())

            # Touch last_used after execution.
            with contextlib.suppress(OSError):
                await asyncio.to_thread(self._touch_last_used_sync, sid_hash)

            if mproc.output_limit_exceeded.is_set():
                raise OutputLimitError(
                    f"Output exceeded {self.config.total_output_cap_bytes} bytes.",
                    **call.capture.kwargs(),
                )
            if kill_exc is not None:
                raise type(kill_exc)(
                    str(kill_exc),
                    **call.capture.kwargs(),
                )
            if timed_out:
                raise ExecTimeoutError(
                    f"Execution timed out after {timeout_seconds}s. Existing files in /work were kept.",
                    **call.capture.kwargs(),
                )

            # Final post-exit disk check catches fast bursts between monitor ticks.
            w_bytes, w_files, _ = await asyncio.to_thread(_scan_dir_usage, work_dir)
            r_bytes, r_files, _ = await asyncio.to_thread(_scan_dir_usage, run_dir)
            if (
                (bytes_already_over and (w_bytes > start_bytes or r_bytes > self.config.session_max_bytes))
                or (not bytes_already_over and w_bytes + r_bytes > self.config.session_max_bytes)
            ):
                raise DiskLimitError(
                    f"Execution was terminated because workspace disk usage "
                    f"exceeded the {_format_bytes(self.config.session_max_bytes)} "
                    f"limit. Existing files in /work were kept; delete unneeded "
                    f"files before continuing.",
                    **call.capture.kwargs(),
                )
            if (
                (files_already_over and (w_files > start_files or r_files > self.config.session_max_files))
                or (not files_already_over and w_files + r_files > self.config.session_max_files)
            ):
                raise DiskLimitError(
                    f"Execution was terminated because workspace file count "
                    f"exceeded the {self.config.session_max_files} file limit. "
                    f"Existing files in /work were kept; delete unneeded files "
                    f"before continuing.",
                    **call.capture.kwargs(),
                )

            return rc, work_dir, run_dir, call.capture, _cleanup
        except BaseException:
            await _run_uninterruptible(_cleanup())
            raise

    @staticmethod
    def _exit_error_message(rc: int, *, over_limit: bool = False) -> str:
        if over_limit:
            return (
                "Execution process ended without a valid result. /work is over its disk "
                "limit, so files can only be deleted until there is room again."
            )
        if rc < 0:
            sig_num = -rc
            try:
                sig_name = signal.Signals(sig_num).name
            except ValueError:
                sig_name = f"signal {sig_num}"
            hint = {
                signal.SIGKILL: " It probably used too much memory.",
                signal.SIGXFSZ: " It wrote a file larger than the size limit of one file.",
            }.get(sig_num, "")
            return (
                f"Execution process was terminated by {sig_name} (signal {sig_num})."
                f"{hint}"
            )
        return (
            f"Execution process exited with code {rc} without producing a valid result. "
            "The Python runtime stops when code makes a symbolic link or writes a "
            "single file above 256 MiB."
        )

    async def run(
        self,
        session_id: str,
        code: str,
        *,
        timeout_seconds: int | None = None,
    ) -> RunResult:
        if not isinstance(code, str):
            raise ValueError("code must be a string")
        if len(code.encode("utf-8")) > MAX_CODE_BYTES:
            raise ValueError(
                f"code is longer than {MAX_CODE_BYTES} bytes; write large content "
                "to files under /work in several smaller calls"
            )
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

        async def _do_run(sid_hash: str, call: _Call) -> RunResult:
            rc, work_dir, run_dir, capture, cleanup = await self._execute_process(
                sid_hash,
                call,
                lambda wd, rd: {
                    "op": "run",
                    "code": code,
                    "work_dir": str(wd),
                    "run_dir": str(rd),
                },
                timeout,
            )
            try:
                await self._phase("reading_result")
                if rc != 0:
                    raise ProcessCrashedError(
                        self._exit_error_message(rc, over_limit=call.over_limit),
                        **capture.kwargs(),
                    )
                try:
                    raw = await asyncio.to_thread(
                        _read_untrusted_file,
                        run_dir,
                        "result.json",
                        MAX_RESULT_JSON_BYTES,
                    )
                    data = json.loads(raw.decode("utf-8"))
                except (_UntrustedFileError, ValueError, RecursionError):
                    raise ProcessCrashedError(
                        "Execution process exited with code 0 without producing a valid result.",
                        **capture.kwargs(),
                    ) from None

                if not isinstance(data, dict) or type(data.get("ok")) is not bool:
                    raise ProcessCrashedError(
                        "Execution process returned malformed result metadata.",
                        **capture.kwargs(),
                    )

                cap_kw = capture.kwargs()
                if data["ok"] is True:
                    val = data.get("value")
                    if val is not None and not isinstance(val, str):
                        raise ProcessCrashedError(
                            "Execution process returned invalid result value.",
                            **cap_kw,
                        )
                    return RunResult(
                        ok=True,
                        value=None if val is None else _clean_text(val),
                        error=None,
                        **cap_kw,
                    )

                err = data.get("error")
                if (
                    not isinstance(err, dict)
                    or not isinstance(err.get("type"), str)
                    or not isinstance(err.get("message"), str)
                    or not isinstance(err.get("traceback"), str)
                ):
                    raise ProcessCrashedError(
                        "Execution process returned invalid error metadata.",
                        **cap_kw,
                    )
                tb = err["traceback"] or f"{err['type']}: {err['message']}"
                return RunResult(
                    ok=False,
                    value=None,
                    error=_clean_text(
                        self._scrub_message(
                            tb, work_dir=work_dir, run_dir=run_dir, sid_hash=sid_hash
                        )
                    ),
                    **cap_kw,
                )
            finally:
                await _run_uninterruptible(cleanup())

        return await self._submit_call(session_id, _do_run)

    async def view_image(
        self,
        session_id: str,
        path: str,
        *,
        max_input_bytes: int = 100 * 1024 * 1024,
        timeout_seconds: int | None = None,
    ) -> ViewResult:
        _validate_guest_path(path, allow_empty=False)
        _resolve_work_path(path, allow_root=False)
        if (
            not isinstance(max_input_bytes, int)
            or isinstance(max_input_bytes, bool)
            or max_input_bytes < 1
        ):
            raise ValueError("max_input_bytes must be a positive integer")
        timeout = (
            self.config.view_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )
        if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout < 1:
            raise ValueError("timeout_seconds must be a positive integer")

        async def _do_view(sid_hash: str, call: _Call) -> ViewResult:
            rc, work_dir, run_dir, capture, cleanup = await self._execute_process(
                sid_hash,
                call,
                lambda wd, rd: {
                    "op": "view",
                    "path": path,
                    "max_input_bytes": max_input_bytes,
                    "max_output_bytes": MAX_VIEW_IMAGE_BYTES,
                    "max_side": MAX_VIEW_IMAGE_SIDE,
                    "work_dir": str(wd),
                    "run_dir": str(rd),
                },
                timeout,
            )
            try:
                await self._phase("reading_result")
                if rc != 0:
                    raise ProcessCrashedError(
                        self._exit_error_message(rc, over_limit=call.over_limit),
                        **capture.kwargs(),
                    )
                try:
                    raw = await asyncio.to_thread(
                        _read_untrusted_file,
                        run_dir,
                        "result.json",
                        MAX_RESULT_JSON_BYTES,
                    )
                    data = json.loads(raw.decode("utf-8"))
                except (_UntrustedFileError, ValueError, RecursionError):
                    raise ProcessCrashedError(
                        "Image viewer ended without a valid result.",
                        **capture.kwargs(),
                    ) from None

                if not isinstance(data, dict) or type(data.get("ok")) is not bool:
                    raise ProcessCrashedError(
                        "Image viewer returned malformed result metadata.",
                        **capture.kwargs(),
                    )

                if data["ok"] is False:
                    err = data.get("error")
                    if (
                        isinstance(err, dict)
                        and isinstance(err.get("type"), str)
                        and isinstance(err.get("message"), str)
                    ):
                        msg = _clean_text(
                            self._scrub_message(
                                err["message"],
                                work_dir=work_dir,
                                run_dir=run_dir,
                                sid_hash=sid_hash,
                            )
                        )
                        kind = _clean_text(err["type"])[:100]
                        if err["type"] == "ViewError":
                            raise ViewError(msg)
                        raise ProcessCrashedError(
                            f"Image viewer failed ({kind}): {msg}",
                            **capture.kwargs(),
                        )
                    raise ProcessCrashedError(
                        "Image viewer returned invalid error metadata.",
                        **capture.kwargs(),
                    )

                out_path = data.get("path")
                orig_w = data.get("orig_width")
                orig_h = data.get("orig_height")
                sent_w = data.get("width")
                sent_h = data.get("height")
                mime = data.get("mime_type")

                if (
                    not isinstance(out_path, str)
                    or not out_path.startswith("/work/")
                    or "\x00" in out_path
                    or len(f"{out_path}.".splitlines()) > 1
                    or type(orig_w) is not int
                    or type(orig_h) is not int
                    or type(sent_w) is not int
                    or type(sent_h) is not int
                    or orig_w <= 0
                    or orig_h <= 0
                    or sent_w <= 0
                    or sent_h <= 0
                    or sent_w > MAX_VIEW_IMAGE_SIDE
                    or sent_h > MAX_VIEW_IMAGE_SIDE
                    or mime not in ("image/png", "image/jpeg")
                ):
                    raise ProcessCrashedError(
                        "Image viewer returned invalid image metadata.",
                        **capture.kwargs(),
                    )

                try:
                    img_bytes = await asyncio.to_thread(
                        _read_untrusted_file,
                        run_dir,
                        "image",
                        MAX_VIEW_IMAGE_BYTES,
                    )
                except _UntrustedFileError:
                    raise ProcessCrashedError(
                        "Image viewer returned missing or invalid image file.",
                        **capture.kwargs(),
                    ) from None

                if not img_bytes or len(img_bytes) > MAX_VIEW_IMAGE_BYTES:
                    raise ProcessCrashedError(
                        "Image viewer returned invalid image size.",
                        **capture.kwargs(),
                    )
                dims = _parse_image_dimensions(mime, img_bytes)
                if dims is None or dims != (sent_w, sent_h):
                    raise ProcessCrashedError(
                        "Image viewer returned image data that does not match its metadata.",
                        **capture.kwargs(),
                    )

                return ViewResult(
                    path=_clean_text(out_path),
                    orig_width=orig_w,
                    orig_height=orig_h,
                    width=sent_w,
                    height=sent_h,
                    mime_type=mime,
                    data=img_bytes,
                )
            finally:
                await _run_uninterruptible(cleanup())

        return await self._submit_call(session_id, _do_view)

    async def import_file(
        self,
        session_id: str,
        fh: BinaryIO,
        name: str,
        size: int,
        path: str,
        *,
        timeout_seconds: int | None = None,
    ) -> ImportResult:
        _validate_guest_path(path, allow_empty=True)
        safe_name = sanitize_filename(name)
        if not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise ValueError("size must be a non-negative integer")
        timeout = (
            self.config.file_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )
        if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout < 1:
            raise ValueError("timeout_seconds must be a positive integer")

        is_dir_hint = (path == "") or path.endswith("/")
        base_guest, base_parts = _resolve_work_path(path, allow_root=True)

        async def _do_import(sid_hash: str, _call: _Call) -> ImportResult:
            work_dir, is_new = await asyncio.to_thread(
                self._ensure_session_dir_sync, sid_hash
            )
            await self._phase("importing")
            cancel_event = threading.Event()

            def _import_sync() -> ImportResult:
                # 1. Resolve whether target is a directory or file without following symlinks.
                if is_dir_hint or not base_parts:
                    target_parts = [*base_parts, safe_name]
                    target_guest = posixpath.join(base_guest, safe_name)
                else:
                    # Inspect base_parts without creating directories first.
                    target_parts = list(base_parts)
                    target_guest = base_guest
                    try:
                        p_fd = _walk_dir_fd(
                            work_dir,
                            base_parts[:-1],
                            create=False,
                            guest_path=base_guest,
                        )
                    except FileOpError as exc:
                        if "File not found:" not in str(exc):
                            raise
                        p_fd = None
                    if p_fd is not None:
                        try:
                            st = os.lstat(base_parts[-1], dir_fd=p_fd)
                            if stat.S_ISLNK(st.st_mode):
                                raise FileOpError(
                                    f"Refusing to follow symbolic link: {base_guest}"
                                )
                            if stat.S_ISDIR(st.st_mode):
                                target_parts = [*base_parts, safe_name]
                                target_guest = posixpath.join(base_guest, safe_name)
                            elif not stat.S_ISREG(st.st_mode):
                                raise FileOpError(
                                    f"Target exists and is not a regular file: {base_guest}"
                                )
                        except FileNotFoundError:
                            pass
                        finally:
                            os.close(p_fd)

                if cancel_event.is_set():
                    raise _CancelledInThread

                # 2. Check existing disk usage before writing.
                cur_bytes, cur_files, _ = _scan_dir_usage(
                    work_dir, stop_event=cancel_event
                )
                if cancel_event.is_set():
                    raise _CancelledInThread

                # 3. Walk/create parent directories with dir_fd + O_NOFOLLOW.
                parent_fd = _walk_dir_fd(
                    work_dir,
                    target_parts[:-1],
                    create=True,
                    guest_path=target_guest,
                )
                tmp_name: str | None = None
                tmp_fd: int | None = None
                try:
                    target_name = target_parts[-1]
                    replaced = False
                    old_size = 0
                    try:
                        st = os.lstat(target_name, dir_fd=parent_fd)
                        if stat.S_ISLNK(st.st_mode):
                            raise FileOpError(
                                f"Refusing to follow symbolic link: {target_guest}"
                            )
                        if stat.S_ISDIR(st.st_mode):
                            raise FileOpError(
                                f"Target path is a directory: {target_guest}"
                            )
                        if not stat.S_ISREG(st.st_mode):
                            raise FileOpError(
                                f"Target exists and is not a regular file: {target_guest}"
                            )
                        replaced = True
                        old_size = st.st_size
                    except FileNotFoundError:
                        pass

                    if cur_bytes - old_size + size > self.config.session_max_bytes:
                        raise DiskLimitError(
                            f"Import exceeds workspace disk limit of "
                            f"{_format_bytes(self.config.session_max_bytes)}. "
                            f"Existing files in /work were kept."
                        )
                    if not replaced and cur_files + 1 > self.config.session_max_files:
                        raise DiskLimitError(
                            f"Import exceeds workspace file limit of "
                            f"{self.config.session_max_files} files. "
                            f"Existing files in /work were kept."
                        )

                    # 4. Write to temporary file in target folder, checking real size and cancellation.
                    for _ in range(16):
                        candidate = f".ws-import-{secrets.token_hex(8)}"
                        try:
                            tmp_fd = os.open(
                                candidate,
                                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                                0o600,
                                dir_fd=parent_fd,
                            )
                            tmp_name = candidate
                            break
                        except FileExistsError:
                            continue
                    if tmp_fd is None or tmp_name is None:
                        raise FileOpError(f"Cannot create temporary file for {target_guest}")

                    total = 0
                    while True:
                        if cancel_event.is_set():
                            raise _CancelledInThread
                        chunk = fh.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        if cancel_event.is_set():
                            raise _CancelledInThread
                        total += len(chunk)
                        if total > size:
                            raise FileOpError(
                                f"Transfer exceeded expected size of {size} bytes."
                            )
                        if cur_bytes - old_size + total > self.config.session_max_bytes:
                            raise DiskLimitError(
                                f"Import exceeds workspace disk limit of "
                                f"{_format_bytes(self.config.session_max_bytes)}. "
                                f"Existing files in /work were kept."
                            )
                        view = memoryview(chunk)
                        while view:
                            if cancel_event.is_set():
                                raise _CancelledInThread
                            written = os.write(tmp_fd, view)
                            view = view[written:]

                    if total != size:
                        raise FileOpError(
                            f"Incomplete transfer: expected {size} bytes, got {total}."
                        )
                    if cancel_event.is_set():
                        raise _CancelledInThread

                    os.fsync(tmp_fd)
                    os.close(tmp_fd)
                    tmp_fd = None

                    if cancel_event.is_set():
                        raise _CancelledInThread

                    os.replace(
                        tmp_name,
                        target_name,
                        src_dir_fd=parent_fd,
                        dst_dir_fd=parent_fd,
                    )
                    tmp_name = None
                    with contextlib.suppress(OSError):
                        os.fsync(parent_fd)
                    self._touch_last_used_sync(sid_hash)
                    return ImportResult(
                        path=target_guest,
                        size=total,
                        replaced=replaced,
                        is_new=is_new,
                    )
                except (FileOpError, DiskLimitError, _CancelledInThread):
                    raise
                except OSError as exc:
                    raise FileOpError(
                        f"Cannot write {target_guest}: {exc.strerror or 'I/O error'}"
                    ) from exc
                finally:
                    if tmp_fd is not None:
                        with contextlib.suppress(OSError):
                            os.close(tmp_fd)
                    if tmp_name is not None:
                        with contextlib.suppress(OSError):
                            os.unlink(tmp_name, dir_fd=parent_fd)
                    os.close(parent_fd)

            worker = asyncio.create_task(asyncio.to_thread(_import_sync))
            try:
                return await asyncio.wait_for(asyncio.shield(worker), timeout=timeout)
            except asyncio.TimeoutError:
                cancel_event.set()
                await _run_uninterruptible(_settled(worker))
                raise ExecTimeoutError(
                    f"Import timed out after {timeout}s. Existing files in /work were kept.",
                    is_new=is_new,
                ) from None
            except BaseException:
                cancel_event.set()
                await _run_uninterruptible(_settled(worker))
                raise

        return await self._submit_call(session_id, _do_import)

    async def export_file(
        self,
        session_id: str,
        path: str,
        store: Any,
        *,
        max_bytes: int | None = None,
        timeout_seconds: int | None = None,
    ) -> ExportResult:
        _validate_guest_path(path, allow_empty=False)
        target_guest, target_parts = _resolve_work_path(path, allow_root=False)
        out_name = sanitize_filename(target_parts[-1])
        limit = (
            max_bytes
            if max_bytes is not None
            else getattr(getattr(store, "config", None), "max_bytes", None)
        )
        timeout = (
            self.config.file_timeout_seconds
            if timeout_seconds is None
            else timeout_seconds
        )
        if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout < 1:
            raise ValueError("timeout_seconds must be a positive integer")

        async def _do_export(sid_hash: str, _call: _Call) -> ExportResult:
            work_dir = self._work_dir(sid_hash)
            if not work_dir.exists():
                raise FileOpError(f"File not found: {target_guest}")

            await self._phase("exporting")

            def _open_sync() -> tuple[int, os.stat_result]:
                parent_fd = _walk_dir_fd(
                    work_dir,
                    target_parts[:-1],
                    create=False,
                    guest_path=target_guest,
                )
                try:
                    try:
                        fd = os.open(
                            target_parts[-1],
                            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                            dir_fd=parent_fd,
                        )
                    except FileNotFoundError:
                        raise FileOpError(f"File not found: {target_guest}") from None
                    except OSError as exc:
                        if exc.errno == errno.ELOOP:
                            raise FileOpError(
                                f"Refusing to follow symbolic link: {target_guest}"
                            ) from exc
                        if exc.errno == errno.ENXIO:
                            # O_NONBLOCK open on a write-only/unopened FIFO or device
                            try:
                                st_l = os.lstat(target_parts[-1], dir_fd=parent_fd)
                                _check_regular_mode(st_l.st_mode, target_guest)
                            except FileOpError:
                                raise
                            except OSError:
                                pass
                        raise FileOpError(
                            f"Cannot open {target_guest}: {exc.strerror or 'I/O error'}"
                        ) from exc
                finally:
                    os.close(parent_fd)

                try:
                    st = os.fstat(fd)
                    _check_regular_mode(st.st_mode, target_guest)
                    if limit is not None and st.st_size > limit:
                        raise FileOpError(
                            f"File is too large ({st.st_size} bytes; limit is {limit} bytes): "
                            f"{target_guest}"
                        )
                    return fd, st
                except BaseException:
                    os.close(fd)
                    raise

            fd, before = await asyncio.to_thread(_open_sync)
            expected_size = before.st_size
            deadline = time.monotonic() + timeout
            read_task: asyncio.Task[bytes] | None = None

            try:
                try:
                    writer_cm = store.open_writer(out_name, expected_size=expected_size)
                except TypeError:
                    writer_cm = store.open_writer(out_name)

                async with writer_cm as writer:
                    total = 0
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise ExecTimeoutError(
                                f"Export timed out after {timeout}s."
                            )
                        want = min(CHUNK_SIZE, (expected_size - total) + 1)
                        read_task = asyncio.create_task(
                            asyncio.to_thread(os.read, fd, want)
                        )
                        try:
                            chunk = await asyncio.wait_for(
                                asyncio.shield(read_task), timeout=remaining
                            )
                        except asyncio.TimeoutError:
                            await _run_uninterruptible(_settled(read_task))
                            raise ExecTimeoutError(
                                f"Export timed out after {timeout}s."
                            ) from None
                        except BaseException:
                            await _run_uninterruptible(_settled(read_task))
                            raise
                        read_task = None

                        if not chunk:
                            break
                        total += len(chunk)
                        if limit is not None and total > limit:
                            raise FileOpError(
                                f"File grew past the {limit}-byte limit while reading: "
                                f"{target_guest}"
                            )
                        if total > expected_size:
                            raise FileOpError(
                                f"File changed while it was read. Wait for its writer, "
                                f"or copy it first: {target_guest}"
                            )
                        await writer.write(chunk)

                    after = await asyncio.to_thread(os.fstat, fd)
                    if total != expected_size or (
                        before.st_size,
                        before.st_mtime_ns,
                    ) != (after.st_size, after.st_mtime_ns):
                        raise FileOpError(
                            f"File changed while it was read. Wait for its writer, "
                            f"or copy it first: {target_guest}"
                        )
                    meta = await writer.commit()

                with contextlib.suppress(OSError):
                    await asyncio.to_thread(self._touch_last_used_sync, sid_hash)
                return ExportResult(
                    path=target_guest,
                    file_id=meta.id,
                    name=meta.name,
                    size=meta.size,
                )
            except WorkspaceError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Wrap FileStore quota/size errors cleanly as WorkspaceError.
                if type(exc).__name__ in ("StorageFullError", "FileTooLargeError"):
                    raise FileOpError(str(exc)) from exc
                raise FileOpError(
                    f"Cannot export {target_guest}: {type(exc).__name__}"
                ) from exc
            finally:
                if read_task is not None and not read_task.done():
                    await _run_uninterruptible(_settled(read_task))
                with contextlib.suppress(OSError):
                    os.close(fd)

        return await self._submit_call(session_id, _do_export)
