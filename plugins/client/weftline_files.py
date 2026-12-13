"""Async HTTP client for the Weftline workspace file staging area.

Streams files in fixed-size chunks using the standard library in a worker
thread so callers never load whole files into memory and never need extra
dependencies. Redirects are refused so the bearer token is never sent to
another host.
"""

from __future__ import annotations

import asyncio
import contextlib
import http.client
import json
import os
import re
import shutil
import socket
import ssl
import stat
import tempfile
import threading
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit

DEFAULT_WORKSPACE_URL = "http://127.0.0.1:8001"
FILE_ID_RE = re.compile(r"^file_[a-z2-7]{26}$")
CHUNK_SIZE = 256 * 1024
_MAX_NAME_BYTES = 200
_ANSI_CSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_ANSI_OSC_RE = re.compile(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")


class FileTransferError(Exception):
    """Readable error for file uploads and downloads."""


class FileHttpError(FileTransferError):
    """HTTP error returned by the workspace file server."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class UploadedFile:
    id: str
    name: str
    size: int
    expires_at: str


@dataclass(frozen=True)
class DownloadedFile:
    id: str
    name: str
    size: int
    path: Path


def is_valid_file_id(file_id: Any) -> bool:
    return isinstance(file_id, str) and bool(FILE_ID_RE.match(file_id))


def format_size(num_bytes: int) -> str:
    """Format a byte count concisely, e.g. '47 KB' or '14.2 MB'."""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    value = float(num_bytes)
    for unit in ("KB", "MB", "GB", "TB"):
        value /= 1024.0
        if value < 1024.0 or unit == "TB":
            text = f"{value:.1f}".rstrip("0").rstrip(".")
            return f"{text} {unit}"
    return f"{num_bytes} B"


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


def sanitize_filename(raw: str | None, *, fallback: str = "file") -> str:
    """Keep only the last path component and strip terminal/control characters."""
    if not raw or not isinstance(raw, str):
        return fallback
    # Strip ANSI escape sequences before removing remaining control characters
    # so escape parameters do not leak into the filename.
    text = _ANSI_OSC_RE.sub("", _ANSI_CSI_RE.sub("", raw))
    parts = [p for p in re.split(r"[/\\]+", text) if p]
    name = parts[-1] if parts else ""
    cleaned = "".join(
        ch for ch in name if unicodedata.category(ch) not in ("Cc", "Cf", "Zl", "Zp")
    ).strip()
    if cleaned in ("", ".", ".."):
        return fallback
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
        return fallback
    return cleaned


def parse_content_disposition_filename(header: str | None) -> str | None:
    """Extract a filename from Content-Disposition, preferring RFC 5987 UTF-8."""
    if not header:
        return None
    # RFC 5987: filename*=UTF-8''percent-encoded
    ext_match = re.search(r"filename\*\s*=\s*([^;]+)", header, flags=re.IGNORECASE)
    if ext_match:
        value = ext_match.group(1).strip().strip('"')
        parts = value.split("'", 2)
        if len(parts) == 3:
            charset = parts[0].strip() or "utf-8"
            try:
                decoded = unquote(parts[2], encoding=charset, errors="replace")
            except LookupError:
                decoded = unquote(parts[2], encoding="utf-8", errors="replace")
            if decoded:
                return decoded
    basic_match = re.search(
        r'filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;\s]+))',
        header,
        flags=re.IGNORECASE,
    )
    if basic_match:
        quoted, bare = basic_match.groups()
        if quoted is not None:
            return re.sub(r"\\(.)", r"\1", quoted)
        if bare:
            return bare
    return None


def _parse_server_error(body: bytes) -> str:
    if not body:
        return ""
    try:
        data = json.loads(body.decode("utf-8", errors="replace"))
    except ValueError:
        return body.decode("utf-8", errors="replace").strip()[:200]
    if isinstance(data, dict) and isinstance(data.get("error"), str):
        return data["error"].strip()
    return ""


def _http_error(status: int, body: bytes) -> FileHttpError:
    detail = _parse_server_error(body)
    if status == 401:
        msg = "unauthorized (check WORKSPACE_FILES_TOKEN)"
    elif status == 404:
        msg = "file not found or expired"
    elif status == 408:
        msg = detail or "upload timed out"
    elif status == 413:
        msg = detail or "file is too large"
    elif status == 507:
        msg = detail or "workspace file storage is full"
    elif 300 <= status < 400:
        msg = f"server returned redirect ({status}); refusing to follow"
    else:
        msg = detail or f"server returned HTTP {status}"
    return FileHttpError(status, msg)


def _copy_new(src: Path, dest: Path) -> None:
    """Copy to a path that must not exist yet."""
    try:
        out = open(dest, "xb")
    except FileExistsError as exc:
        raise FileTransferError(f"file already exists: {dest}") from exc
    try:
        with out, open(src, "rb") as fh:
            shutil.copyfileobj(fh, out)
    except BaseException:
        with contextlib.suppress(OSError):
            dest.unlink()
        raise


class FileClient:
    """Async client for POST /files and GET /files/{id}."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout: float = 30.0,
    ) -> None:
        parsed = urlsplit(base_url.strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"invalid workspace URL: {base_url!r}")
        self.base_url = base_url.rstrip("/")
        self._scheme = parsed.scheme
        self._host = parsed.hostname
        self._port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self._base_path = parsed.path.rstrip("/")
        self._token = token
        self._timeout = timeout

    def _connect(self) -> http.client.HTTPConnection:
        if self._scheme == "https":
            ctx = ssl.create_default_context()
            return http.client.HTTPSConnection(
                self._host, self._port, timeout=self._timeout, context=ctx
            )
        return http.client.HTTPConnection(self._host, self._port, timeout=self._timeout)

    def _abort_connection(
        self,
        lock: threading.Lock,
        holder: list[http.client.HTTPConnection | None],
    ) -> None:
        with lock:
            conn = holder[0]
        if conn is None:
            return
        sock = conn.sock
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            conn.close()

    async def _run_cancellable(self, fn: Any) -> Any:
        cancel_event = threading.Event()
        lock = threading.Lock()
        holder: list[http.client.HTTPConnection | None] = [None]
        task = asyncio.create_task(asyncio.to_thread(fn, cancel_event, lock, holder))
        try:
            return await asyncio.shield(task)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            # Ours, not the network's: a full disk, a folder we cannot write to.
            raise FileTransferError(str(exc)) from exc
        except asyncio.CancelledError:
            cancel_event.set()
            self._abort_connection(lock, holder)
            # Wait for the worker thread to finish cleaning up any temp file.
            with contextlib.suppress(BaseException):
                await task
            raise

    async def upload(self, path: str | Path) -> UploadedFile:
        """Stream a regular file to POST /files and return its metadata."""
        return await self._run_cancellable(
            lambda cancel, lock, holder: self._upload_sync(
                Path(os.path.expanduser(str(path))), cancel, lock, holder
            )
        )

    async def download(
        self, file_id: str, target: str | Path | None = None
    ) -> DownloadedFile:
        """Stream GET /files/{file_id} to disk without overwriting existing files."""
        if not is_valid_file_id(file_id):
            raise FileTransferError(f"invalid file ID: {file_id!r}")
        raw_target = str(target) if target is not None else None
        dir_hint = bool(raw_target and raw_target.endswith((os.sep, "/")))
        target_path = (
            Path(os.path.expanduser(raw_target)) if raw_target is not None else None
        )
        return await self._run_cancellable(
            lambda cancel, lock, holder: self._download_sync(
                file_id, target_path, dir_hint, cancel, lock, holder
            )
        )

    def _open_regular_file(self, path: Path) -> tuple[Any, int]:
        # O_NONBLOCK prevents hanging forever if the path is a FIFO with no writer.
        flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
        try:
            fd = os.open(path, flags)
        except FileNotFoundError as exc:
            raise FileTransferError(f"file not found: {path}") from exc
        except IsADirectoryError as exc:
            raise FileTransferError(f"cannot upload a directory: {path}") from exc
        except OSError as exc:
            raise FileTransferError(
                f"cannot open {path}: {exc.strerror or exc}"
            ) from exc
        try:
            st = os.fstat(fd)
            if stat.S_ISDIR(st.st_mode):
                raise FileTransferError(f"cannot upload a directory: {path}")
            if stat.S_ISFIFO(st.st_mode):
                raise FileTransferError(f"cannot upload a FIFO/pipe: {path}")
            if not stat.S_ISREG(st.st_mode):
                raise FileTransferError(f"not a regular file: {path}")
            return os.fdopen(fd, "rb"), st.st_size
        except BaseException:
            os.close(fd)
            raise

    def _upload_sync(
        self,
        path: Path,
        cancel: threading.Event,
        lock: threading.Lock,
        holder: list[http.client.HTTPConnection | None],
    ) -> UploadedFile:
        fh, size = self._open_regular_file(path)
        conn: http.client.HTTPConnection | None = None
        try:
            if cancel.is_set():
                raise asyncio.CancelledError
            if size == 0 and fh.read(1):  # like the files in /proc
                raise FileTransferError(
                    f"the size of this file is unknown, copy it first: {path}"
                )
            conn = self._connect()
            with lock:
                holder[0] = conn
            req_path = f"{self._base_path}/files?name={quote(path.name, safe='')}"
            try:
                conn.putrequest("POST", req_path)
                conn.putheader("Authorization", f"Bearer {self._token}")
                conn.putheader("Content-Type", "application/octet-stream")
                conn.putheader("Content-Length", str(size))
                conn.endheaders()
            except OSError as exc:
                if cancel.is_set():
                    raise asyncio.CancelledError from exc
                raise FileTransferError(
                    f"cannot connect to workspace server at {self.base_url}"
                ) from exc

            sent = 0
            send_error: OSError | None = None
            while sent < size:
                if cancel.is_set():
                    raise asyncio.CancelledError
                chunk = fh.read(min(CHUNK_SIZE, size - sent))
                if not chunk:
                    raise FileTransferError(
                        f"file shrank while reading ({sent} of {size} bytes): {path}"
                    )
                try:
                    conn.send(chunk)
                except OSError as exc:
                    if cancel.is_set():
                        raise asyncio.CancelledError from exc
                    # The server may have rejected the request early (401/413/507)
                    # and closed the socket before reading the whole body. Try to
                    # read its response before reporting a transport error.
                    send_error = exc
                    break
                sent += len(chunk)

            if cancel.is_set():
                raise asyncio.CancelledError

            try:
                resp = conn.getresponse()
                body = resp.read(64 * 1024)
            except (http.client.HTTPException, OSError) as exc:
                if cancel.is_set():
                    raise asyncio.CancelledError from exc
                if send_error is not None:
                    raise FileTransferError(
                        f"upload interrupted: {send_error.strerror or send_error}"
                    ) from send_error
                raise FileTransferError(
                    f"connection to workspace server lost: {exc}"
                ) from exc

            if resp.status != 201:
                raise _http_error(resp.status, body)

            try:
                data = json.loads(body.decode("utf-8"))
            except ValueError as exc:
                raise FileTransferError("server returned invalid JSON") from exc

            file_id = data.get("id") if isinstance(data, dict) else None
            if not is_valid_file_id(file_id):
                raise FileTransferError("server returned an invalid file ID")
            return UploadedFile(
                id=file_id,
                name=sanitize_filename(data.get("name"), fallback=path.name or "file"),
                size=int(data.get("size", size)),
                expires_at=str(data.get("expires_at", "")),
            )
        finally:
            fh.close()
            with lock:
                holder[0] = None
            if conn is not None:
                with contextlib.suppress(OSError):
                    conn.close()

    def _resolve_download_dest(
        self,
        file_id: str,
        server_name: str,
        target: Path | None,
        *,
        dir_hint: bool = False,
    ) -> Path:
        if target is None:
            dest = Path.cwd() / server_name
        elif target.is_dir() or dir_hint:
            if not target.is_dir():
                raise FileTransferError(f"directory does not exist: {target}")
            dest = target / server_name
        else:
            if not target.parent.is_dir():
                raise FileTransferError(f"directory does not exist: {target.parent}")
            dest = target
        if dest.exists() or dest.is_symlink():
            raise FileTransferError(f"file already exists: {dest}")
        return dest

    def _download_sync(
        self,
        file_id: str,
        target: Path | None,
        dir_hint: bool,
        cancel: threading.Event,
        lock: threading.Lock,
        holder: list[http.client.HTTPConnection | None],
    ) -> DownloadedFile:
        conn: http.client.HTTPConnection | None = None
        tmp_path: Path | None = None
        tmp_fh: Any = None
        try:
            if cancel.is_set():
                raise asyncio.CancelledError
            conn = self._connect()
            with lock:
                holder[0] = conn
            req_path = f"{self._base_path}/files/{quote(file_id, safe='')}"
            try:
                conn.request(
                    "GET",
                    req_path,
                    headers={"Authorization": f"Bearer {self._token}"},
                )
                resp = conn.getresponse()
            except (http.client.HTTPException, OSError) as exc:
                if cancel.is_set():
                    raise asyncio.CancelledError from exc
                raise FileTransferError(
                    f"cannot connect to workspace server at {self.base_url}"
                ) from exc

            if resp.status != 200:
                body = resp.read(64 * 1024)
                raise _http_error(resp.status, body)

            raw_name = parse_content_disposition_filename(
                resp.getheader("Content-Disposition")
            )
            server_name = sanitize_filename(raw_name, fallback=file_id)
            dest = self._resolve_download_dest(
                file_id, server_name, target, dir_hint=dir_hint
            )

            raw_cl = resp.getheader("Content-Length")
            expected_len: int | None = None
            if raw_cl is not None:
                try:
                    expected_len = int(raw_cl)
                except ValueError as exc:
                    raise FileTransferError(
                        f"server sent invalid Content-Length: {raw_cl!r}"
                    ) from exc
                if expected_len < 0:
                    raise FileTransferError("server sent negative Content-Length")

            fd, tmp_str = tempfile.mkstemp(prefix=".weftline-dl-", dir=dest.parent)
            tmp_path = Path(tmp_str)
            tmp_fh = os.fdopen(fd, "wb")

            received = 0
            while True:
                if cancel.is_set():
                    raise asyncio.CancelledError
                try:
                    chunk = resp.read(CHUNK_SIZE)
                except (
                    http.client.IncompleteRead,
                    http.client.HTTPException,
                    OSError,
                ) as exc:
                    if cancel.is_set():
                        raise asyncio.CancelledError from exc
                    raise FileTransferError(
                        f"incomplete download: connection lost after {received} bytes"
                    ) from exc
                if not chunk:
                    break
                tmp_fh.write(chunk)
                received += len(chunk)

            if expected_len is not None and received != expected_len:
                raise FileTransferError(
                    f"incomplete download: expected {expected_len} bytes, got {received}"
                )

            tmp_fh.flush()
            tmp_fh.close()
            tmp_fh = None

            # Link into place without overwriting if the target appeared concurrently.
            try:
                os.link(tmp_path, dest)
            except FileExistsError as exc:
                raise FileTransferError(f"file already exists: {dest}") from exc
            except OSError:
                # Fallback on filesystems without hardlinks.
                _copy_new(tmp_path, dest)
            tmp_path.unlink()
            tmp_path = None

            return DownloadedFile(
                id=file_id,
                name=server_name,
                size=received,
                path=dest,
            )
        finally:
            if tmp_fh is not None:
                with contextlib.suppress(OSError):
                    tmp_fh.close()
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    tmp_path.unlink()
            with lock:
                holder[0] = None
            if conn is not None:
                with contextlib.suppress(OSError):
                    conn.close()
