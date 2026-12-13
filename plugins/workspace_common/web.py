"""Shared HTTP/MCP helpers, auth middleware, and /files routes for workspace plugins."""

from __future__ import annotations

import asyncio
import hmac
import json
import os
from collections import OrderedDict
from collections.abc import AsyncIterator
from typing import Any

from mcp.server.fastmcp import Context
from mcp.types import CallToolResult, TextContent
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from files import (
    CHUNK_SIZE,
    FileNotFoundOrExpiredError,
    FileStore,
    FileTooLargeError,
    StorageFullError,
    content_disposition_header,
)

MAX_REPLY_BYTES = 48 * 1024 - 1


def parse_port(default: int = 8001, *, env_var: str = "WORKSPACE_PORT") -> int:
    raw = os.environ.get(env_var, str(default)).strip()
    try:
        port = int(raw)
    except ValueError as exc:
        raise ValueError(f"{env_var} must be an integer, got {raw!r}") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"{env_var} must be between 1 and 65535, got {port}")
    return port


def parse_call_id_cache_size(
    default: int = 4096, *, env_var: str = "WORKSPACE_CALL_ID_CACHE_SIZE"
) -> int:
    raw = os.environ.get(env_var, str(default)).strip()
    try:
        size = int(raw)
    except ValueError as exc:
        raise ValueError(f"{env_var} must be an integer, got {raw!r}") from exc
    if size < 1:
        raise ValueError(f"{env_var} must be >= 1, got {size}")
    return size


def clamp_reply(text: str) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_REPLY_BYTES:
        return text
    suffix = "\n[reply truncated to fit 48 KB limit]"
    limit = MAX_REPLY_BYTES - len(suffix.encode("utf-8"))
    cut = encoded[:limit]
    while cut and (cut[-1] & 0xC0) == 0x80:
        cut = cut[:-1]
    if cut and cut[-1] >= 0xC0:
        cut = cut[:-1]
    return cut.decode("utf-8", errors="ignore") + suffix


def extract_call_id(ctx: Context | None) -> str | None:
    if ctx is None:
        return None
    meta = ctx.request_context.meta
    if meta is None:
        return None
    val = meta.model_dump().get("weftline/call_id")
    return val if isinstance(val, str) and val else None


class SeenCallIds:
    """Bounded FIFO set of recently seen MCP call IDs."""

    def __init__(self, max_size: int = 4096) -> None:
        if max_size < 1:
            raise ValueError(f"max_size must be >= 1, got {max_size}")
        self._max_size = max_size
        self._seen: OrderedDict[str, None] = OrderedDict()

    def record(self, call_id: str | None) -> bool:
        """Record call_id; return False if it was already seen."""
        if call_id is None:
            return True
        if call_id in self._seen:
            return False
        self._seen[call_id] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
        return True


def text_result(text: str, *, is_error: bool = False) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=text)],
        isError=is_error,
    )


class AuthMiddleware:
    """Enforces separate Bearer tokens for /files* and everything else."""

    def __init__(
        self,
        app: Any,
        *,
        token: str = "",
        files_token: str = "",
    ) -> None:
        self._app = app
        self._mcp_expected = f"Bearer {token}".encode("utf-8") if token else None
        self._files_expected = (
            f"Bearer {files_token}".encode("utf-8") if files_token else None
        )

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = scope.get("path", "")
        is_files = path == "/files" or path.startswith("/files/")
        if is_files and self._files_expected is not None:
            expected = self._files_expected
            json_error = True
        else:
            expected = self._mcp_expected
            json_error = False

        if expected is not None:
            auth_value = b""
            for key, value in scope.get("headers", ()):
                if key.lower() == b"authorization":
                    auth_value = value
                    break
            if not hmac.compare_digest(auth_value, expected):
                if json_error:
                    body = json.dumps({"error": "Unauthorized"}).encode("utf-8")
                    ctype = b"application/json"
                else:
                    body = b"Unauthorized\n"
                    ctype = b"text/plain; charset=utf-8"
                await send(
                    {
                        "type": "http.response.start",
                        "status": 401,
                        "headers": [
                            (b"content-type", ctype),
                            (b"www-authenticate", b"Bearer"),
                            (b"content-length", str(len(body)).encode("ascii")),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": body})
                return

        await self._app(scope, receive, send)


def _json_error(status_code: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status_code=status_code)


def build_file_routes(store: FileStore) -> list[Route]:
    async def upload_file(request: Request) -> Response:
        name = request.query_params.get("name", "")
        raw_cl = request.headers.get("content-length")
        expected_size: int | None = None
        if raw_cl is not None:
            try:
                expected_size = int(raw_cl)
            except ValueError:
                return _json_error(400, "Invalid Content-Length header.")
            if expected_size < 0:
                return _json_error(400, "Invalid Content-Length header.")

        try:
            async with store.open_writer(name, expected_size=expected_size) as writer:
                stream_it = request.stream().__aiter__()
                stall = store.config.stall_timeout_seconds
                while True:
                    try:
                        chunk = await asyncio.wait_for(
                            stream_it.__anext__(), timeout=stall
                        )
                    except StopAsyncIteration:
                        break
                    except asyncio.TimeoutError:
                        return _json_error(
                            408, f"Upload stalled for {stall:.0f}s without data."
                        )
                    except ClientDisconnect:
                        return _json_error(499, "Client disconnected during upload.")
                    if chunk:
                        if expected_size is not None and (
                            writer.size + len(chunk) > expected_size
                        ):
                            return _json_error(
                                400, "Request body exceeded Content-Length."
                            )
                        await writer.write(chunk)
                if expected_size is not None and writer.size != expected_size:
                    return _json_error(400, "Incomplete upload body.")
                meta = await writer.commit()
        except FileTooLargeError as exc:
            return _json_error(413, str(exc))
        except StorageFullError as exc:
            return _json_error(507, str(exc))
        except ValueError as exc:
            return _json_error(400, str(exc))

        return JSONResponse(meta.to_public_dict(), status_code=201)

    async def download_file(request: Request) -> Response:
        file_id = request.path_params.get("file_id", "")
        try:
            fh, meta = await store.open_read(file_id)
        except FileNotFoundOrExpiredError:
            return _json_error(404, "File not found.")

        async def body() -> AsyncIterator[bytes]:
            try:
                while True:
                    chunk = await asyncio.to_thread(fh.read, CHUNK_SIZE)
                    if not chunk:
                        break
                    yield chunk
            finally:
                await asyncio.to_thread(fh.close)

        headers = {
            "Content-Disposition": content_disposition_header(meta.name),
            "X-Content-Type-Options": "nosniff",
            "Content-Length": str(meta.size),
        }
        return StreamingResponse(
            body(),
            media_type="application/octet-stream",
            headers=headers,
        )

    return [
        Route("/files", upload_file, methods=["POST"]),
        Route("/files/{file_id:path}", download_file, methods=["GET"]),
    ]
