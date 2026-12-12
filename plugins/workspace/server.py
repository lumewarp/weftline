"""FastMCP streamable HTTP server and file staging API for the workspace plugin."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hmac
import json
import os
import sys
from collections import OrderedDict
from collections.abc import AsyncIterator
from typing import Annotated, Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ImageContent, TextContent, ToolAnnotations
from pydantic import Field
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from files import (
    CHUNK_SIZE,
    FileNotFoundOrExpiredError,
    FileStore,
    FileStoreConfig,
    FileTooLargeError,
    StorageFullError,
    content_disposition_header,
)
from sandbox import (
    OutputLimitError,
    RunResult,
    SandboxConfig,
    SandboxManager,
    WorkspaceError,
    check_kvm,
)

MAX_REPLY_BYTES = 48 * 1024 - 1


def _parse_port() -> int:
    raw = os.environ.get("WORKSPACE_PORT", "8001").strip()
    try:
        port = int(raw)
    except ValueError as exc:
        raise ValueError(f"WORKSPACE_PORT must be an integer, got {raw!r}") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"WORKSPACE_PORT must be between 1 and 65535, got {port}")
    return port


def _parse_call_id_cache_size() -> int:
    raw = os.environ.get("WORKSPACE_CALL_ID_CACHE_SIZE", "4096").strip()
    try:
        size = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"WORKSPACE_CALL_ID_CACHE_SIZE must be an integer, got {raw!r}"
        ) from exc
    if size < 1:
        raise ValueError(f"WORKSPACE_CALL_ID_CACHE_SIZE must be >= 1, got {size}")
    return size


def _clamp_reply(text: str) -> str:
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


def _format_run_result(result: RunResult, config: SandboxConfig) -> str:
    lines = [f"exit_code: {result.exit_code}"]
    if result.vm_is_new:
        lines.append(
            "note: new workspace VM started (no files from earlier runs exist in /work)"
        )
    if result.stdout_truncated:
        lines.append(f"note: stdout truncated to first {config.stdout_cap_bytes} bytes")
    if result.stderr_truncated:
        lines.append(f"note: stderr truncated to first {config.stderr_cap_bytes} bytes")
    if result.stdout:
        lines.append("--- stdout ---")
        lines.append(result.stdout)
    if result.stderr:
        lines.append("--- stderr ---")
        lines.append(result.stderr)
    return _clamp_reply("\n".join(lines))


def _format_output_limit(exc: OutputLimitError, config: SandboxConfig) -> str:
    lines = [f"error: {exc}"]
    if exc.vm_is_new:
        lines.append(
            "note: new workspace VM started (no files from earlier runs exist in /work)"
        )
    if exc.stdout_truncated:
        lines.append(f"note: stdout truncated to first {config.stdout_cap_bytes} bytes")
    if exc.stderr_truncated:
        lines.append(f"note: stderr truncated to first {config.stderr_cap_bytes} bytes")
    if exc.stdout:
        lines.append("--- stdout ---")
        lines.append(exc.stdout)
    if exc.stderr:
        lines.append("--- stderr ---")
        lines.append(exc.stderr)
    return _clamp_reply("\n".join(lines))


def _extract_call_id(ctx: Context | None) -> str | None:
    if ctx is None:
        return None
    meta = ctx.request_context.meta
    if meta is None:
        return None
    val = meta.model_dump().get("rosetta/call_id")
    return val if isinstance(val, str) and val else None


def _text_result(text: str, *, is_error: bool = False) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=text)],
        isError=is_error,
    )


class _AuthMiddleware:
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


def build_tool_description(
    config: SandboxConfig, *, files_enabled: bool = False
) -> str:
    extra = "If you have the view tool, use it to look at pictures you made. " + (
        "To give a file to the user, use the export tool. " if files_enabled else ""
    )
    return (
        "Run a shell command in an isolated Linux microVM (working directory /work). "
        "Available environment: bash, Python 3.12 with pandas, scipy, matplotlib, and "
        "tabulate, plus git and ripgrep (rg). There is no network access. "
        "Files written under /work persist for later calls, but running processes and "
        "in-memory variables may not persist across calls. "
        f"{extra}"
        f"Default timeout is {config.default_timeout_seconds}s; maximum timeout is "
        f"{config.max_timeout_seconds}s."
    )


def _json_error(status_code: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status_code=status_code)


def _build_file_routes(store: FileStore) -> list[Route]:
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


def create_app(
    config: SandboxConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8001,
    token: str = "",
    files_token: str = "",
    call_id_cache_size: int = 4096,
    manager: SandboxManager | None = None,
    file_store_config: FileStoreConfig | None = None,
    file_store: FileStore | None = None,
) -> tuple[Any, SandboxManager]:
    if token and files_token and hmac.compare_digest(token, files_token):
        raise ValueError("WORKSPACE_TOKEN and WORKSPACE_FILES_TOKEN must not be equal")

    mgr = manager if manager is not None else SandboxManager(config)
    files_enabled = bool(files_token)
    store: FileStore | None = None
    if files_enabled:
        if file_store is not None:
            store = file_store
        else:
            fcfg = (
                file_store_config
                if file_store_config is not None
                else FileStoreConfig.from_env(config.msb_home)
            )
            store = FileStore(fcfg)

    view_max_input = (
        store.config.max_bytes
        if store is not None
        else (
            file_store_config.max_bytes
            if file_store_config is not None
            else 100 * 1024 * 1024
        )
    )

    seen_call_ids: OrderedDict[str, None] = OrderedDict()

    mcp = FastMCP(
        "workspace",
        host=host,
        port=port,
        streamable_http_path="/mcp",
        stateless_http=False,
        log_level="WARNING",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )

    run_annotations = ToolAnnotations(
        readOnlyHint=False,
        destructiveHint=True,
        idempotentHint=False,
        openWorldHint=False,
    )

    @mcp.tool(
        name="run",
        description=build_tool_description(config, files_enabled=files_enabled),
        annotations=run_annotations,
    )
    async def run(
        session_id: Annotated[str, Field(description="Filled in by core.")],
        command: Annotated[str, Field(description="Shell command to execute.")],
        timeout_seconds: Annotated[
            int,
            Field(description="Command timeout in seconds."),
        ] = config.default_timeout_seconds,
        ctx: Context | None = None,
    ) -> CallToolResult:
        call_id = _extract_call_id(ctx)
        if call_id is not None:
            if call_id in seen_call_ids:
                return _text_result(
                    "Repeated call_id: this command was already submitted and will not "
                    "be executed twice.",
                    is_error=True,
                )
            seen_call_ids[call_id] = None
            if len(seen_call_ids) > call_id_cache_size:
                seen_call_ids.popitem(last=False)

        try:
            result = await mgr.run(session_id, command, timeout_seconds=timeout_seconds)
        except OutputLimitError as exc:
            return _text_result(_format_output_limit(exc, config), is_error=True)
        except (WorkspaceError, ValueError) as exc:
            return _text_result(str(exc), is_error=True)

        return _text_result(_format_run_result(result, config), is_error=False)

    view_annotations = ToolAnnotations(
        readOnlyHint=True,
        destructiveHint=False,
        idempotentHint=True,
        openWorldHint=False,
    )

    @mcp.tool(
        name="view",
        description=(
            "Inspect an image file in the workspace microVM (relative paths are "
            "under /work). Large images are resized to at most 1568 px on the "
            "long side and re-encoded as PNG or JPEG."
        ),
        annotations=view_annotations,
    )
    async def view(
        session_id: Annotated[str, Field(description="Filled in by core.")],
        path: Annotated[
            str,
            Field(description="Path to the image file in the VM (relative to /work)."),
        ],
    ) -> CallToolResult:
        try:
            res = await mgr.view_image(session_id, path, max_input_bytes=view_max_input)
        except (WorkspaceError, ValueError) as exc:
            return _text_result(str(exc), is_error=True)

        info = (
            f"Image {res.path} "
            f"(original {res.orig_width}x{res.orig_height}, "
            f"sent {res.width}x{res.height}, {res.mime_type}, {len(res.data)} bytes)"
        )
        encoded = base64.b64encode(res.data).decode("ascii")
        return CallToolResult(
            content=[
                TextContent(type="text", text=info),
                ImageContent(type="image", data=encoded, mimeType=res.mime_type),
            ],
            isError=False,
        )

    if store is not None:
        import_annotations = ToolAnnotations(
            readOnlyHint=False,
            destructiveHint=True,
            idempotentHint=True,
            openWorldHint=False,
        )

        @mcp.tool(
            name="import",
            description=(
                "Copy a staged file (by file_id) into the workspace microVM. "
                "Relative paths are under /work; a path ending in / or an existing "
                "directory keeps the file's original name."
            ),
            annotations=import_annotations,
        )
        async def import_tool(
            session_id: Annotated[str, Field(description="Filled in by core.")],
            file_id: Annotated[str, Field(description="Staged file ID (file_...).")],
            path: Annotated[
                str,
                Field(description="Destination path in the VM (relative to /work)."),
            ],
        ) -> CallToolResult:
            try:
                fh, meta = await store.open_read(file_id)
            except FileNotFoundOrExpiredError:
                return _text_result("File not found or expired.", is_error=True)
            try:
                res = await mgr.import_file(session_id, fh, meta.name, meta.size, path)
            except (WorkspaceError, ValueError) as exc:
                return _text_result(str(exc), is_error=True)
            finally:
                await asyncio.to_thread(fh.close)

            lines = [
                f"Imported {res.path} ({res.size} bytes)"
                + (" (replaced existing file)" if res.replaced else "")
            ]
            if res.vm_is_new:
                lines.append(
                    "note: new workspace VM started (no files from earlier runs exist in /work)"
                )
            return _text_result("\n".join(lines), is_error=False)

        export_annotations = ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
            idempotentHint=False,
            openWorldHint=False,
        )

        @mcp.tool(
            name="export",
            description=(
                "Export a regular file from the workspace microVM (relative paths "
                "are under /work) to the staging area and return its file_id."
            ),
            annotations=export_annotations,
        )
        async def export_tool(
            session_id: Annotated[str, Field(description="Filled in by core.")],
            path: Annotated[
                str,
                Field(description="Path to the file in the VM (relative to /work)."),
            ],
        ) -> CallToolResult:
            try:
                res = await mgr.export_file(session_id, path, store)
            except (WorkspaceError, ValueError) as exc:
                return _text_result(str(exc), is_error=True)

            text = (
                f"Exported {res.path}\n"
                f"file_id: {res.file_id}\n"
                f"name: {res.name}\n"
                f"size: {res.size} bytes"
            )
            return _text_result(text, is_error=False)

    app: Any = mcp.streamable_http_app()
    if store is not None:
        app.router.routes.extend(_build_file_routes(store))

    serve_mcp = app.router.lifespan_context

    # Not FastMCP's `lifespan`: that one runs once per client session. Not around
    # uvicorn either: after SIGTERM it ends the process before returning.
    @contextlib.asynccontextmanager
    async def lifespan(starlette: Any) -> AsyncIterator[None]:
        if store is not None:
            await store.start()
        await mgr.start()
        try:
            async with serve_mcp(starlette):
                yield
        finally:
            if store is not None:
                await store.close()
            await mgr.close()

    app.router.lifespan_context = lifespan
    if token or files_token:
        app = _AuthMiddleware(app, token=token, files_token=files_token)
    return app, mgr


def main() -> None:
    try:
        config = SandboxConfig.from_env()
        host = os.environ.get("WORKSPACE_HOST", "127.0.0.1").strip() or "127.0.0.1"
        port = _parse_port()
        token = os.environ.get("WORKSPACE_TOKEN", "")
        files_token = os.environ.get("WORKSPACE_FILES_TOKEN", "")
        cache_size = _parse_call_id_cache_size()
        file_store_config = FileStoreConfig.from_env(config.msb_home)
        check_kvm()
        app, _ = create_app(
            config,
            host=host,
            port=port,
            token=token,
            files_token=files_token,
            call_id_cache_size=cache_size,
            file_store_config=file_store_config,
        )
    except Exception as exc:
        print(f"workspace startup error: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1) from None

    print(
        f"workspace server: http://{host}:{port}/mcp image={config.image}"
        + (" files=enabled" if files_token else " files=disabled"),
        file=sys.stderr,
        flush=True,
    )
    uvicorn.run(
        app,
        host=host,
        port=port,
        log_level="warning",
        # A running command would keep its connection, and so the server, open.
        timeout_graceful_shutdown=1,
    )


if __name__ == "__main__":
    main()
