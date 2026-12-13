#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
"""Add SOUL.md and USER.md before each Weftline run.

CONTEXT_PLUGIN_TOKEN=... uv run plugins/context/context.py
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import signal
import stat
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from weftline_plugin import FatalError, WeftlineClient

DEFAULT_URL = "ws://127.0.0.1:8787/plugin/v1"
DEFAULT_DIR = Path(__file__).resolve().parents[2] / "examples/config/context"
DEFAULT_USER_KEYS = "cli.user_id"

MAX_FILE_BYTES = 12 * 1024
MAX_TOTAL_BYTES = 30 * 1024
CUT_NOTICE = "[cut: file is longer than 12 KiB]"

AGENT_RE = re.compile(r"[A-Za-z0-9_-]+")
# Core wraps the text of users in this tag.
BACKGROUND_TAG_RE = re.compile(r"<(\s*/?\s*background[^>]*)>", re.IGNORECASE)
ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,127}")
KEY_RE = re.compile(r"([a-z0-9][a-z0-9_-]*)\.([A-Za-z0-9_][A-Za-z0-9_-]*)")


def log(message: str) -> None:
    print(f"context: {message}", file=sys.stderr, flush=True)


def parse_user_keys(raw: str) -> list[tuple[str, str]]:
    keys: list[tuple[str, str]] = []
    for part in raw.split(","):
        key = part.strip()
        match = KEY_RE.fullmatch(key)
        if not match:
            raise ValueError(f"malformed CONTEXT_USER_KEYS entry: {key!r}")
        plugin = match.group(1)
        if any(plugin == other for _, other in keys):
            # They would share one folder: the value of one could name a user of the other.
            raise ValueError(f"CONTEXT_USER_KEYS has two keys of plugin {plugin!r}")
        keys.append((key, plugin))
    return keys


def valid_user_id(value: object, label: str) -> str | None:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        log(f"ignoring invalid {label}: {value!r}")
        return None
    text = str(value)
    if not ID_RE.fullmatch(text):
        log(f"ignoring invalid {label}: {value!r}")
        return None
    return text


def _decode_and_cut(raw: bytes, path: Path) -> str | None:
    if len(raw) <= MAX_FILE_BYTES:
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError:
            log(f"non-UTF-8 file skipped: {path}")
            return None

    notice_bytes = len(b"\n" + CUT_NOTICE.encode("utf-8"))
    budget = MAX_FILE_BYTES - notice_bytes
    nl = raw.rfind(b"\n", 0, budget + 1)
    if nl > budget * 3 // 4:  # an earlier one would drop too much
        chunk = raw[:nl]
    else:
        # Back up past UTF-8 continuation bytes so we never split a character.
        end = budget
        while end > 0 and (raw[end] & 0xC0) == 0x80:
            end -= 1
        chunk = raw[:end]
    try:
        prefix = chunk.decode("utf-8")
    except UnicodeDecodeError:
        log(f"non-UTF-8 file skipped: {path}")
        return None
    log(f"file longer than 12 KiB, cut: {path}")
    return f"{prefix}\n{CUT_NOTICE}" if prefix else CUT_NOTICE


def _open_soul(base_dir: Path, path: Path) -> int:
    """Symlinks are fine here (mounted ConfigMaps use them), but not out of the folder."""
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(base_dir):
        raise OSError("it leads out of CONTEXT_DIR")
    return os.open(resolved, os.O_RDONLY | os.O_NONBLOCK)


def _open_user(base_dir: Path, path: Path) -> int:
    """A user may control this folder one day: follow no link below CONTEXT_DIR."""
    directory = os.open(base_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.relative_to(base_dir).parts[:-1]:
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            child = os.open(part, flags, dir_fd=directory)
            os.close(directory)
            directory = child
        flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
        fd = os.open(path.name, flags, dir_fd=directory)
    finally:
        os.close(directory)
    if os.fstat(fd).st_nlink > 1:
        os.close(fd)
        raise OSError("it has more than one hard link")
    return fd


def read_context_file(
    base_dir: Path, path: Path, opener: Callable[[Path, Path], int]
) -> tuple[bool, str | None]:
    """Return (exists, text). Missing files return (False, None) without logging."""
    if not os.path.lexists(path):
        return False, None
    try:
        with os.fdopen(opener(base_dir, path), "rb") as handle:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                raise OSError("it is not a regular file")
            raw = handle.read(MAX_FILE_BYTES + 1)
    except (OSError, RuntimeError) as exc:  # RuntimeError: symlink loop, Python < 3.13
        log(f"cannot read {path}: {exc}")
        return True, None
    text = _decode_and_cut(raw, path)
    if text is None or not text.strip():
        return True, None
    return True, text


def build_reply(
    base_dir: Path, user_keys: list[tuple[str, str]], params: dict[str, Any]
) -> dict[str, Any]:
    instructions: list[dict[str, str]] = []
    background: list[dict[str, str]] = []
    total_bytes = 0

    exists, soul = False, None
    agent = params.get("agent")
    if isinstance(agent, str) and AGENT_RE.fullmatch(agent):
        own = base_dir / "agents" / agent / "SOUL.md"
        exists, soul = read_context_file(base_dir, own, _open_soul)
    if not exists:
        _, soul = read_context_file(base_dir, base_dir / "SOUL.md", _open_soul)
    if soul is not None:
        instructions.append({"name": "soul", "text": soul})
        total_bytes += len(b"soul") + len(soul.encode("utf-8"))

    context = params.get("context")
    if isinstance(context, dict):
        for key, plugin in user_keys:
            if key not in context:
                continue
            uid = valid_user_id(context[key], key)
            if uid is None:
                continue
            path = base_dir / "users" / plugin / uid / "USER.md"
            _, user_text = read_context_file(base_dir, path, _open_user)
            if user_text is None:
                continue
            user_text = BACKGROUND_TAG_RE.sub(r"[\1]", user_text).replace("\0", "")
            part_bytes = len(b"user") + len(user_text.encode("utf-8"))
            if total_bytes + part_bytes > MAX_TOTAL_BYTES:
                log(f"omitting user context for {key}: total answer exceeds 30 KiB")
                continue
            background.append({"name": "user", "text": user_text})
            total_bytes += part_bytes

    data: dict[str, list[dict[str, str]]] = {}
    if instructions:
        data["instructions"] = instructions
    if background:
        data["background"] = background
    if not data:
        return {"action": "continue"}
    return {"action": "modify", "data": data}


async def amain() -> int:
    token = os.environ.get("CONTEXT_PLUGIN_TOKEN")
    if not token:
        log("error: CONTEXT_PLUGIN_TOKEN is not set")
        return 1

    raw_dir = os.environ.get("CONTEXT_DIR")
    context_dir = Path(raw_dir) if raw_dir else DEFAULT_DIR
    if not context_dir.is_dir():
        log(f"error: CONTEXT_DIR does not exist or is not a directory: {context_dir}")
        return 1
    base_dir = context_dir.resolve()

    raw_keys = os.environ.get("CONTEXT_USER_KEYS", DEFAULT_USER_KEYS)
    try:
        user_keys = parse_user_keys(raw_keys)
    except ValueError as exc:
        log(f"error: {exc}")
        return 1

    url = os.environ.get("WEFTLINE_URL", DEFAULT_URL)
    log(f"reading SOUL.md and USER.md from {base_dir}")

    async def on_hook(params: dict[str, Any]) -> dict[str, Any]:
        if params.get("point") != "run.before" or params.get("mode") != "mutate":
            return {"action": "continue"}
        return await asyncio.to_thread(build_reply, base_dir, user_keys, params)

    client = WeftlineClient(
        url,
        token,
        "context/0.1.0",
        hooks=["run.before"],
        on_hook=on_hook,
        request_timeout=30,
    )

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    client_task = asyncio.create_task(client.run())
    stop_task = asyncio.create_task(stop.wait())
    code = 0
    try:
        done, _ = await asyncio.wait(
            {client_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
        )
        if client_task in done:
            try:
                await client_task
            except FatalError as exc:
                log(f"error: {exc}")
                code = 1
            except Exception as exc:  # noqa: BLE001
                log(f"error: {exc!r}")
                code = 1
    finally:
        await client.close()
        for task in (client_task, stop_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(client_task, stop_task, return_exceptions=True)
    return code


def main() -> int:
    try:
        return asyncio.run(amain())
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
