"""Staging area for files moving into and out of workspace sandboxes."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import math
import os
import re
import secrets
import sys
import tempfile
import time
import unicodedata
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import quote

FILE_ID_RE = re.compile(r"^file_[a-z2-7]{26}$")
_BASE32_ALPHABET = "abcdefghijklmnopqrstuvwxyz234567"
_MAX_NAME_BYTES = 200
CHUNK_SIZE = 256 * 1024


class FileStoreError(Exception):
    """Base error for file staging operations."""


class FileNotFoundOrExpiredError(FileStoreError):
    """Raised when a file ID is malformed, unknown, or expired."""


class FileTooLargeError(FileStoreError):
    """Raised when a single file exceeds the configured per-file limit."""


class StorageFullError(FileStoreError):
    """Raised when accepting more bytes would exceed the total staging quota."""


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


def _log(event: str, **fields: Any) -> None:
    parts = [f"workspace_files {event}"]
    for key, value in fields.items():
        parts.append(f"{key}={value}")
    print(" ".join(parts), file=sys.stderr, flush=True)


def generate_file_id() -> str:
    return "file_" + "".join(secrets.choice(_BASE32_ALPHABET) for _ in range(26))


def is_valid_file_id(file_id: Any) -> bool:
    return isinstance(file_id, str) and bool(FILE_ID_RE.match(file_id))


def format_rfc3339(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _truncate_utf8(text: str, max_bytes: int) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    cut = raw[:max_bytes]
    while cut and (cut[-1] & 0xC0) == 0x80:
        cut = cut[:-1]
    if cut and cut[-1] >= 0xC0:
        cut = cut[:-1]
    return cut.decode("utf-8", errors="ignore")


def sanitize_filename(raw: str | None) -> str:
    """Keep only the last path component, strip control/line-break chars, cap length."""
    if not raw or not isinstance(raw, str):
        return "file"
    # Take the last non-empty component across both POSIX and Windows separators.
    parts = [p for p in re.split(r"[/\\]+", raw) if p]
    name = parts[-1] if parts else ""
    # Strip control, format, and Unicode line/paragraph separator characters.
    cleaned = "".join(
        ch for ch in name if unicodedata.category(ch) not in ("Cc", "Cf", "Zl", "Zp")
    ).strip()
    if cleaned in ("", ".", ".."):
        return "file"
    if len(cleaned.encode("utf-8")) > _MAX_NAME_BYTES:
        stem, dot, ext = cleaned.rpartition(".")
        if dot and stem and len(ext.encode("utf-8")) <= 24:
            suffix = "." + ext
            budget = _MAX_NAME_BYTES - len(suffix.encode("utf-8"))
            cleaned = _truncate_utf8(stem, max(1, budget)) + suffix
        else:
            cleaned = _truncate_utf8(cleaned, _MAX_NAME_BYTES)
    cleaned = cleaned.strip()
    if cleaned in ("", ".", ".."):
        return "file"
    return cleaned


def content_disposition_header(name: str) -> str:
    """Build an attachment Content-Disposition with RFC 5987 UTF-8 encoding."""
    safe = sanitize_filename(name)
    ascii_chars = []
    for ch in safe:
        code = ord(ch)
        if 0x20 <= code <= 0x7E and ch not in ('"', "\\", ";"):
            ascii_chars.append(ch)
        else:
            ascii_chars.append("_")
    fallback = "".join(ascii_chars).strip() or "file"
    encoded = quote(safe, safe="")
    return f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}"


@dataclass(frozen=True)
class FileStoreConfig:
    root_dir: Path
    max_bytes: int = 100 * 1024 * 1024
    total_bytes: int = 5 * 1024 * 1024 * 1024
    expire_seconds: float = 604800.0
    stall_timeout_seconds: float = 30.0
    reap_interval_seconds: float = 60.0

    @classmethod
    def from_env(cls, root_dir: str | Path) -> FileStoreConfig:
        max_b = _parse_int("WORKSPACE_FILES_MAX_BYTES", 100 * 1024 * 1024, minimum=1)
        total_b = _parse_int(
            "WORKSPACE_FILES_TOTAL_BYTES", 5 * 1024 * 1024 * 1024, minimum=1
        )
        if total_b < max_b:
            raise ValueError(
                f"WORKSPACE_FILES_TOTAL_BYTES ({total_b}) must be >= "
                f"WORKSPACE_FILES_MAX_BYTES ({max_b})"
            )
        expire_s = _parse_float("WORKSPACE_FILES_EXPIRE_SECONDS", 604800.0)
        stall_s = _parse_float("WORKSPACE_FILES_STALL_SECONDS", 30.0)
        default_reap = max(0.05, min(60.0, expire_s / 4.0))
        reap_s = _parse_float("WORKSPACE_FILES_REAP_INTERVAL_SECONDS", default_reap)
        return cls(
            root_dir=Path(root_dir) / "files",
            max_bytes=max_b,
            total_bytes=total_b,
            expire_seconds=expire_s,
            stall_timeout_seconds=stall_s,
            reap_interval_seconds=reap_s,
        )


@dataclass(frozen=True)
class FileMeta:
    id: str
    name: str
    size: int
    created_at: float
    expires_at: float

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "size": self.size,
            "expires_at": format_rfc3339(self.expires_at),
        }

    def to_disk_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "size": self.size,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
        }

    @classmethod
    def from_disk_dict(cls, data: dict[str, Any]) -> FileMeta:
        fid = data["id"]
        if not is_valid_file_id(fid):
            raise ValueError("invalid id")
        return cls(
            id=fid,
            name=sanitize_filename(data["name"]),
            size=int(data["size"]),
            created_at=float(data["created_at"]),
            expires_at=float(data["expires_at"]),
        )


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _unlink_quiet(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink()


async def _run_uninterruptible(coro: Any) -> Any:
    """Finish cleanup even if further cancellations arrive."""
    task = asyncio.create_task(coro)
    cancelled = False
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        if not task.cancelled():
            task.exception()
        raise asyncio.CancelledError
    return task.result()


def _disk_error(exc: BaseException) -> BaseException:
    if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
        return StorageFullError("The disk of the workspace server is full.")
    return exc


class FileWriter:
    """Streams bytes to a temp file, enforcing per-file and total quotas."""

    def __init__(
        self,
        store: FileStore,
        name: str,
        tmp_path: Path,
        fh: BinaryIO,
        reserved: int,
        max_bytes: int,
    ) -> None:
        self._store = store
        self.name = name
        self._tmp_path = tmp_path
        self._fh: BinaryIO | None = fh
        self._reserved = reserved
        self._max_bytes = max_bytes
        self.size = 0
        self._committed = False
        self._closed = False

    async def write(self, chunk: bytes) -> None:
        if self._closed or self._fh is None:
            raise FileStoreError("FileWriter is closed")
        if not chunk:
            return
        new_size = self.size + len(chunk)
        if new_size > self._max_bytes:
            raise FileTooLargeError(
                f"File exceeds maximum size of {self._max_bytes} bytes."
            )
        if new_size > self._reserved:
            extra = new_size - self._reserved
            await self._store._reserve_more(extra)
            self._reserved += extra
        try:
            await asyncio.to_thread(self._fh.write, chunk)
        except OSError as exc:
            raise _disk_error(exc) from exc
        self.size = new_size

    async def commit(self) -> FileMeta:
        if self._closed or self._fh is None:
            raise FileStoreError("FileWriter is closed")
        fh = self._fh
        self._fh = None
        self._closed = True
        now = time.time()
        meta = FileMeta(
            id=generate_file_id(),
            name=self.name,
            size=self.size,
            created_at=now,
            expires_at=now + self._store.config.expire_seconds,
        )
        # Not interrupted halfway: the files and the accounting must agree.
        try:
            await _run_uninterruptible(self._commit(fh, meta))
        except asyncio.CancelledError:
            if self._committed:  # nobody will ever learn its ID
                await _run_uninterruptible(self._store.discard(meta))
            raise
        return meta

    async def _commit(self, fh: BinaryIO, meta: FileMeta) -> None:
        try:
            await asyncio.to_thread(
                self._store._finalize_sync, fh, self._tmp_path, meta
            )
        except BaseException as exc:
            await asyncio.to_thread(
                self._store._cleanup_failed_commit, self._tmp_path, meta.id
            )
            raise _disk_error(exc) from exc
        await self._store._commit_accounting(meta, self._reserved)
        self._reserved = 0
        self._committed = True

    async def abort(self) -> None:
        if self._committed:
            return
        fh = self._fh
        self._fh = None
        self._closed = True
        reserved = self._reserved
        self._reserved = 0
        try:
            await asyncio.to_thread(self._abort_sync, fh, self._tmp_path)
        finally:
            if reserved:
                await self._store._release_reservation(reserved)

    @staticmethod
    def _abort_sync(fh: BinaryIO | None, tmp_path: Path) -> None:
        if fh is not None:
            with contextlib.suppress(OSError):
                fh.close()
        _unlink_quiet(tmp_path)


class FileStore:
    """Manages immutable staged files on disk under <root_dir>/files."""

    def __init__(self, config: FileStoreConfig) -> None:
        self.config = config
        self._root = config.root_dir
        self._tmp_dir = self._root / ".tmp"
        self._lock = asyncio.Lock()
        self._files: dict[str, FileMeta] = {}
        self._used_bytes = 0
        self._reserved_bytes = 0
        self._reaper_task: asyncio.Task[None] | None = None
        self._closed = False

    def _bin_path(self, file_id: str) -> Path:
        return self._root / f"{file_id}.bin"

    def _meta_path(self, file_id: str) -> Path:
        return self._root / f"{file_id}.json"

    async def start(self) -> None:
        self._closed = False
        files, used = await asyncio.to_thread(self._init_and_scan_sync)
        async with self._lock:
            self._files = files
            self._used_bytes = used
            self._reserved_bytes = 0
        await self.reap_expired()
        self._reaper_task = asyncio.create_task(self._reaper_loop())

    async def close(self) -> None:
        self._closed = True
        if self._reaper_task is not None:
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reaper_task
            self._reaper_task = None

    def _init_and_scan_sync(self) -> tuple[dict[str, FileMeta], int]:
        self._root.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(self._root, 0o700)
        self._tmp_dir.mkdir(parents=True, exist_ok=True)
        # Remove leftovers from a previously killed server.
        for entry in self._tmp_dir.iterdir():
            if entry.is_file() or entry.is_symlink():
                _unlink_quiet(entry)

        files: dict[str, FileMeta] = {}
        used = 0
        seen_bins: set[str] = set()
        for entry in list(self._root.iterdir()):
            if entry.name == ".tmp":
                continue
            if entry.name.endswith(".json"):
                fid = entry.name[:-5]
                bin_path = self._bin_path(fid)
                if not is_valid_file_id(fid) or not bin_path.is_file():
                    _unlink_quiet(entry)
                    continue
                try:
                    raw = json.loads(entry.read_text("utf-8"))
                    meta = FileMeta.from_disk_dict(raw)
                    st = bin_path.stat()
                    if meta.id != fid or st.st_size != meta.size:
                        raise ValueError("size or id mismatch")
                except Exception:
                    _unlink_quiet(entry)
                    _unlink_quiet(bin_path)
                    continue
                files[fid] = meta
                used += meta.size
                seen_bins.add(fid)
        # Remove orphan .bin files without a valid .json (e.g. SIGKILL mid-rename).
        for entry in list(self._root.iterdir()):
            if entry.name == ".tmp":
                continue
            if entry.name.endswith(".bin"):
                fid = entry.name[:-4]
                if fid not in seen_bins:
                    _unlink_quiet(entry)
            elif not entry.name.endswith(".json"):
                _unlink_quiet(entry)
        return files, used

    def _finalize_sync(self, fh: BinaryIO, tmp_bin: Path, meta: FileMeta) -> None:
        tmp_meta = self._tmp_dir / f"{meta.id}.json.tmp"
        try:
            fh.flush()
            os.fsync(fh.fileno())
            fh.close()

            meta_bytes = json.dumps(meta.to_disk_dict()).encode("utf-8")
            fd = os.open(tmp_meta, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, meta_bytes)
                os.fsync(fd)
            finally:
                os.close(fd)

            os.replace(tmp_bin, self._bin_path(meta.id))
            os.replace(tmp_meta, self._meta_path(meta.id))
            _fsync_dir(self._root)
        except BaseException:
            with contextlib.suppress(OSError):
                fh.close()
            _unlink_quiet(tmp_bin)
            _unlink_quiet(tmp_meta)
            raise

    def _cleanup_failed_commit(self, tmp_bin: Path, file_id: str) -> None:
        _unlink_quiet(tmp_bin)
        _unlink_quiet(self._tmp_dir / f"{file_id}.json.tmp")
        _unlink_quiet(self._meta_path(file_id))
        _unlink_quiet(self._bin_path(file_id))

    async def _reserve_more(self, amount: int) -> None:
        if amount <= 0:
            return
        async with self._lock:
            if (
                self._used_bytes + self._reserved_bytes + amount
                > self.config.total_bytes
            ):
                await self._reap_expired_locked()
            if (
                self._used_bytes + self._reserved_bytes + amount
                > self.config.total_bytes
            ):
                raise StorageFullError("File staging area is full.")
            self._reserved_bytes += amount

    async def _release_reservation(self, amount: int) -> None:
        if amount <= 0:
            return
        async with self._lock:
            self._reserved_bytes = max(0, self._reserved_bytes - amount)

    async def _commit_accounting(self, meta: FileMeta, reserved: int) -> None:
        async with self._lock:
            self._reserved_bytes = max(0, self._reserved_bytes - reserved)
            self._files[meta.id] = meta
            self._used_bytes += meta.size

    async def discard(self, meta: FileMeta) -> None:
        async with self._lock:
            if self._files.pop(meta.id, None) is not None:
                self._used_bytes -= meta.size
        await asyncio.to_thread(self._delete_files_sync, [meta.id])

    @contextlib.asynccontextmanager
    async def open_writer(
        self,
        name: str | None,
        *,
        expected_size: int | None = None,
        max_bytes: int | None = None,
    ) -> AsyncIterator[FileWriter]:
        limit = self.config.max_bytes if max_bytes is None else max_bytes
        safe_name = sanitize_filename(name)
        reserved = 0
        if expected_size is not None:
            if expected_size < 0:
                raise ValueError("expected_size must be >= 0")
            if expected_size > limit:
                raise FileTooLargeError(f"File exceeds maximum size of {limit} bytes.")
            if expected_size > 0:
                await self._reserve_more(expected_size)
                reserved = expected_size
        tmp_path: Path | None = None
        fh: BinaryIO | None = None
        create_task = asyncio.create_task(asyncio.to_thread(self._create_temp_sync))
        try:
            tmp_path, fh = await asyncio.shield(create_task)
        except BaseException as exc:
            if not create_task.done():
                await _run_uninterruptible(asyncio.wait({create_task}))
            if not create_task.cancelled() and create_task.exception() is None:
                c_path, c_fh = create_task.result()
                await _run_uninterruptible(
                    asyncio.to_thread(FileWriter._abort_sync, c_fh, c_path)
                )
            if reserved:
                await _run_uninterruptible(self._release_reservation(reserved))
            raise _disk_error(exc)
        writer = FileWriter(self, safe_name, tmp_path, fh, reserved, limit)
        try:
            yield writer
        finally:
            if not writer._committed:
                await _run_uninterruptible(writer.abort())

    def _create_temp_sync(self) -> tuple[Path, BinaryIO]:
        self._tmp_dir.mkdir(parents=True, exist_ok=True)
        fd, path_str = tempfile.mkstemp(
            prefix="upload-", suffix=".bin", dir=self._tmp_dir
        )
        return Path(path_str), os.fdopen(fd, "wb")

    async def open_read(self, file_id: str) -> tuple[BinaryIO, FileMeta]:
        """Validate, check expiry, and return an open file handle and metadata."""
        if not is_valid_file_id(file_id):
            raise FileNotFoundOrExpiredError("File not found.")
        now = time.time()
        async with self._lock:
            meta = self._files.get(file_id)
            if meta is None or meta.expires_at <= now:
                raise FileNotFoundOrExpiredError("File not found.")
        bin_path = self._bin_path(file_id)
        try:
            fh = await asyncio.to_thread(self._open_bin_sync, bin_path, meta.size)
        except OSError as exc:
            raise FileNotFoundOrExpiredError("File not found.") from exc
        return fh, meta

    @staticmethod
    def _open_bin_sync(path: Path, expected_size: int) -> BinaryIO:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        try:
            st = os.fstat(fd)
            if st.st_size != expected_size:
                raise OSError("unexpected file size")
            return os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise

    async def reap_expired(self) -> int:
        async with self._lock:
            return await self._reap_expired_locked()

    async def _reap_expired_locked(self) -> int:
        now = time.time()
        expired = [meta for meta in self._files.values() if meta.expires_at <= now]
        if not expired:
            return 0
        for meta in expired:
            self._files.pop(meta.id, None)
            self._used_bytes = max(0, self._used_bytes - meta.size)
        await asyncio.to_thread(self._delete_files_sync, [m.id for m in expired])
        _log("reaped_expired", count=len(expired))
        return len(expired)

    def _delete_files_sync(self, file_ids: list[str]) -> None:
        for fid in file_ids:
            # Remove metadata first so the file disappears atomically.
            _unlink_quiet(self._meta_path(fid))
            _unlink_quiet(self._bin_path(fid))

    async def _reaper_loop(self) -> None:
        while not self._closed:
            await asyncio.sleep(self.config.reap_interval_seconds)
            if self._closed:
                break
            try:
                await self.reap_expired()
            except Exception as exc:
                _log("reaper_failed", error=type(exc).__name__)
