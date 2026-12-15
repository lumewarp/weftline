"""File command helpers (/upload, /download, /image, and export hints) for cli_chat.py."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from weftline_files import (
    DEFAULT_WORKSPACE_URL,
    FileClient,
    FileTransferError,
    UploadedFile,
    format_size,
    is_valid_file_id,
    sanitize_filename,
)
from weftline_plugin import ConnectionLost, WeftlineClient, WeftlineError
from terminal import Screen, one_line

_SIZE_RE = re.compile(r"^(\d+)(?:\s+bytes)?$", re.IGNORECASE)
MAX_ATTACHED_IMAGES = 10


@dataclass(frozen=True)
class AttachedImage:
    blob_id: str
    name: str
    size: int


def file_client_from_env() -> FileClient | None:
    """Build a FileClient when WORKSPACE_FILES_TOKEN is set, else None."""
    token = os.environ.get("WORKSPACE_FILES_TOKEN", "").strip()
    if not token:
        return None
    url = os.environ.get("WORKSPACE_URL", "").strip() or DEFAULT_WORKSPACE_URL
    return FileClient(url, token)


def strip_matching_quotes(text: str) -> str:
    value = text.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
        return value[1:-1]
    return value


def format_attachments(text: str, attachments: list[UploadedFile]) -> str:
    """Append one 'Attached file: ...' line per uploaded file after the message."""
    if not attachments:
        return text
    lines = [
        f"Attached file: {item.id} ({one_line(item.name)}, {format_size(item.size)})"
        for item in attachments
    ]
    return text + "\n" + "\n".join(lines)


def format_input_parts(
    text: str,
    attachments: list[UploadedFile],
    images: list[AttachedImage],
) -> list[dict[str, str]]:
    """Put the text (with workspace file lines) before the images."""
    parts: list[dict[str, str]] = []
    full_text = format_attachments(text, attachments)
    if full_text.strip():
        parts.append({"type": "text", "text": full_text})
    for image in images:
        parts.append({"type": "image", "blob_id": image.blob_id})
    return parts


def _client_error_text(exc: Exception) -> str:
    if isinstance(exc, WeftlineError):
        return f"{exc.code}: {one_line(exc.message)}"
    if isinstance(exc, ConnectionLost):
        return one_line(str(exc) or "connection lost")
    if isinstance(exc, TimeoutError):
        return "timed out"
    if isinstance(exc, OSError):
        return one_line(exc.strerror or str(exc))
    return one_line(str(exc))


async def handle_image(
    client: WeftlineClient | None,
    raw_arg: str,
    images: list[AttachedImage],
    screen: Screen,
) -> None:
    if client is None:
        screen.line("[image] not connected")
        return
    path_arg = strip_matching_quotes(raw_arg)
    if not path_arg:
        screen.line("[image] usage: /image <file>")
        return
    if len(images) >= MAX_ATTACHED_IMAGES:
        screen.line(
            f"[image] at most {MAX_ATTACHED_IMAGES} images can be attached to one message"
        )
        return
    path = Path(os.path.expanduser(path_arg))
    name = path.name or path_arg
    try:
        size = path.stat().st_size
    except OSError as exc:
        screen.line(
            f"[image] upload failed: {one_line(name)}: {_client_error_text(exc)}"
        )
        return
    try:
        blob_id = await client.upload_image(path)
    except (WeftlineError, ConnectionLost, TimeoutError, OSError, ValueError) as exc:
        screen.line(
            f"[image] upload failed: {one_line(name)}: {_client_error_text(exc)}"
        )
        return
    images.append(AttachedImage(blob_id=blob_id, name=name, size=size))
    screen.line(
        f"[image] {one_line(name)} ({format_size(size)}) is attached to your next message"
    )


def format_export_hint(tool: object, outcome: object, text: object) -> str | None:
    """Build a download hint line for a completed *.export tool result, if valid."""
    if outcome != "ok" or not isinstance(tool, str) or not tool.endswith(".export"):
        return None
    if not isinstance(text, str) or not text:
        return None

    file_id: str | None = None
    name: str | None = None
    size: int | None = None
    for raw_line in text.split("\n"):
        key, sep, value = raw_line.partition(":")
        if not sep:
            continue
        k = key.strip().lower()
        v = value.strip()
        if k == "file_id" and file_id is None:
            file_id = v
        elif k == "name" and name is None:
            name = v
        elif k == "size" and size is None:
            m = _SIZE_RE.match(v)
            if m:
                size = int(m.group(1))

    if not is_valid_file_id(file_id):
        return None
    safe_name = one_line(sanitize_filename(name, fallback=file_id))
    if size is not None:
        return f"[file] {safe_name} ({format_size(size)}): /download {file_id}"
    return f"[file] {safe_name}: /download {file_id}"


async def handle_upload(
    client: FileClient | None,
    raw_arg: str,
    attachments: list[UploadedFile],
    screen: Screen,
) -> None:
    if client is None:
        screen.line(
            "[file] file transfers are not configured (set WORKSPACE_FILES_TOKEN)"
        )
        return
    path_arg = strip_matching_quotes(raw_arg)
    if not path_arg:
        screen.line("[file] usage: /upload <file>")
        return
    try:
        uploaded = await client.upload(path_arg)
    except FileTransferError as exc:
        screen.line(f"[file] upload failed: {one_line(exc)}")
        return
    attachments.append(uploaded)
    screen.line(
        f"[file] {one_line(uploaded.name)} ({format_size(uploaded.size)}) "
        "is attached to your next message"
    )


async def handle_download(
    client: FileClient | None,
    raw_arg: str,
    screen: Screen,
) -> None:
    if client is None:
        screen.line(
            "[file] file transfers are not configured (set WORKSPACE_FILES_TOKEN)"
        )
        return
    arg = raw_arg.strip()
    if not arg:
        screen.line("[file] usage: /download <file_id> [path]")
        return
    file_id, _, where_raw = arg.partition(" ")
    where = strip_matching_quotes(where_raw) if where_raw.strip() else None
    try:
        downloaded = await client.download(file_id, target=where)
    except FileTransferError as exc:
        screen.line(f"[file] download failed: {one_line(exc)}")
        return
    screen.line(
        f"[file] saved {one_line(downloaded.path)} ({format_size(downloaded.size)})"
    )
