"""FastMCP streamable HTTP server and file staging API for the workspace plugin."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hmac
import os
import sys
from collections.abc import AsyncIterator
from typing import Annotated, Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ImageContent, TextContent, ToolAnnotations
from pydantic import Field

from files import (
    FileNotFoundOrExpiredError,
    FileStore,
    FileStoreConfig,
)
from sandbox import (
    OutputLimitError,
    RunResult,
    SandboxConfig,
    SandboxManager,
    WorkspaceError,
    check_kvm,
)
from web import (
    AuthMiddleware,
    SeenCallIds,
    build_file_routes,
    clamp_reply,
    extract_call_id,
    parse_call_id_cache_size,
    parse_port,
    text_result,
)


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
    return clamp_reply("\n".join(lines))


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
    return clamp_reply("\n".join(lines))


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

    seen_call_ids = SeenCallIds(call_id_cache_size)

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
        if not seen_call_ids.record(extract_call_id(ctx)):
            return text_result(
                "Repeated call_id: this command was already submitted and will not "
                "be executed twice.",
                is_error=True,
            )

        try:
            result = await mgr.run(session_id, command, timeout_seconds=timeout_seconds)
        except OutputLimitError as exc:
            return text_result(_format_output_limit(exc, config), is_error=True)
        except (WorkspaceError, ValueError) as exc:
            return text_result(str(exc), is_error=True)

        return text_result(_format_run_result(result, config), is_error=False)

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
            return text_result(str(exc), is_error=True)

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
                return text_result("File not found or expired.", is_error=True)
            try:
                res = await mgr.import_file(session_id, fh, meta.name, meta.size, path)
            except (WorkspaceError, ValueError) as exc:
                return text_result(str(exc), is_error=True)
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
            return text_result("\n".join(lines), is_error=False)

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
                return text_result(str(exc), is_error=True)

            text = (
                f"Exported {res.path}\n"
                f"file_id: {res.file_id}\n"
                f"name: {res.name}\n"
                f"size: {res.size} bytes"
            )
            return text_result(text, is_error=False)

    app: Any = mcp.streamable_http_app()
    if store is not None:
        app.router.routes.extend(build_file_routes(store))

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
        app = AuthMiddleware(app, token=token, files_token=files_token)
    return app, mgr


def main() -> None:
    try:
        config = SandboxConfig.from_env()
        host = os.environ.get("WORKSPACE_HOST", "127.0.0.1").strip() or "127.0.0.1"
        port = parse_port()
        token = os.environ.get("WORKSPACE_TOKEN", "")
        files_token = os.environ.get("WORKSPACE_FILES_TOKEN", "")
        cache_size = parse_call_id_cache_size()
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
