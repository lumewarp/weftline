"""FastMCP streamable HTTP server and file staging API for the workspace-slim plugin."""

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

import launch
from files import (
    FileNotFoundOrExpiredError,
    FileStore,
    FileStoreConfig,
)
from sandbox import (
    ExecutionKilledError,
    RunResult,
    SandboxConfig,
    SandboxManager,
    WorkspaceError,
)
from web import (
    MAX_REPLY_BYTES,
    AuthMiddleware,
    SeenCallIds,
    build_file_routes,
    clamp_reply,
    extract_call_id,
    parse_call_id_cache_size,
    parse_port,
    text_result,
)

_STDOUT_REPLY_SUFFIX = "\n[stdout truncated to fit 48 KB reply limit]"
_STDERR_REPLY_SUFFIX = "\n[stderr truncated to fit 48 KB reply limit]"


def _truncate_utf8_bytes(text: str, max_bytes: int, suffix: str) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    suffix_bytes = suffix.encode("utf-8")
    if max_bytes <= len(suffix_bytes):
        return suffix.lstrip("\n")
    limit = max_bytes - len(suffix_bytes)
    cut = encoded[:limit]
    while cut and (cut[-1] & 0xC0) == 0x80:
        cut = cut[:-1]
    if cut and cut[-1] >= 0xC0:
        cut = cut[:-1]
    return cut.decode("utf-8", errors="ignore") + suffix


def _error_summary(traceback_text: str | None) -> str:
    if not traceback_text:
        return "execution failed"
    lines = [line.strip() for line in traceback_text.splitlines() if line.strip()]
    while lines and lines[-1] == "... (truncated at 16 KiB)":
        lines.pop()
    if not lines:
        return "execution failed"
    summary = lines[-1]
    if len(summary) > 200:
        summary = summary[:197] + "..."
    return summary


def _assemble_reply(
    header_lines: list[str],
    *,
    stdout: str,
    stderr: str,
    tail_sections: list[tuple[str, str]],
) -> str:
    """Assemble reply within MAX_REPLY_BYTES, shortening stdout before stderr and
    never cutting tail_sections (value or traceback) when they fit."""

    def _render(out: str, err: str) -> str:
        parts = list(header_lines)
        if out:
            parts.append("--- stdout ---")
            parts.append(out)
        if err:
            parts.append("--- stderr ---")
            parts.append(err)
        for label, body in tail_sections:
            parts.append(f"--- {label} ---")
            parts.append(body)
        return "\n".join(parts)

    full = _render(stdout, stderr)
    if len(full.encode("utf-8")) <= MAX_REPLY_BYTES:
        return full

    cur_out = stdout
    cur_err = stderr

    if cur_out:
        without_out = _render("", cur_err)
        overhead = len(without_out.encode("utf-8")) + len("\n--- stdout ---\n".encode("utf-8"))
        budget = MAX_REPLY_BYTES - overhead
        if budget > 0:
            cur_out = _truncate_utf8_bytes(cur_out, budget, _STDOUT_REPLY_SUFFIX)
        else:
            cur_out = _STDOUT_REPLY_SUFFIX.lstrip("\n")
        candidate = _render(cur_out, cur_err)
        if len(candidate.encode("utf-8")) <= MAX_REPLY_BYTES:
            return candidate

    if cur_err:
        without_err = _render(cur_out, "")
        overhead = len(without_err.encode("utf-8")) + len("\n--- stderr ---\n".encode("utf-8"))
        budget = MAX_REPLY_BYTES - overhead
        if budget > 0:
            cur_err = _truncate_utf8_bytes(cur_err, budget, _STDERR_REPLY_SUFFIX)
        else:
            cur_err = _STDERR_REPLY_SUFFIX.lstrip("\n")
        candidate = _render(cur_out, cur_err)
        if len(candidate.encode("utf-8")) <= MAX_REPLY_BYTES:
            return candidate

    return clamp_reply(_render(cur_out, cur_err))


def _format_run_result(result: RunResult, config: SandboxConfig) -> str:
    header = ["ok" if result.ok else f"error: {_error_summary(result.error)}"]
    if result.is_new:
        header.append(
            "note: new workspace started (no files from earlier runs exist in /work)"
        )
    if result.stdout_truncated:
        header.append(f"note: stdout truncated to first {config.stdout_cap_bytes} bytes")
    if result.stderr_truncated:
        header.append(f"note: stderr truncated to first {config.stderr_cap_bytes} bytes")

    tail: list[tuple[str, str]] = []
    if result.ok and result.value is not None:
        tail.append(("value", result.value))
    elif not result.ok and result.error:
        tail.append(("traceback", result.error))

    return _assemble_reply(
        header,
        stdout=result.stdout,
        stderr=result.stderr,
        tail_sections=tail,
    )


def _format_killed_error(exc: ExecutionKilledError, config: SandboxConfig) -> str:
    header = [f"error: {exc}"]
    if exc.is_new:
        header.append(
            "note: new workspace started (no files from earlier runs exist in /work)"
        )
    if exc.stdout_truncated:
        header.append(f"note: stdout truncated to first {config.stdout_cap_bytes} bytes")
    if exc.stderr_truncated:
        header.append(f"note: stderr truncated to first {config.stderr_cap_bytes} bytes")

    return _assemble_reply(
        header,
        stdout=exc.stdout,
        stderr=exc.stderr,
        tail_sections=[],
    )


def build_tool_description(
    config: SandboxConfig, *, files_enabled: bool = False
) -> str:
    extra = "If you have the view tool, use it to look at pictures you made. " + (
        "To give a file to the user, use the export tool. " if files_enabled else ""
    )
    return (
        "Run Python 3.14 code in an isolated Pyodide sandbox (working directory /work; "
        "this is Python, not a shell). Available libraries: pandas, scipy, matplotlib, "
        "tabulate, Pillow, and sqlite3. There is no network access, no pip, no "
        "subprocess, and no symbolic links. Each call runs in a new process (about 2 to "
        "5 seconds to start); only files written under /work persist across calls. The "
        "value of the last expression is returned automatically, like in a notebook. To "
        "run a script file from /work with arguments, set sys.argv = ['script.py', ...] "
        "and call _ = runpy.run_path('/work/script.py', run_name='__main__'). "
        f"{extra}"
        f"Default timeout is {config.default_timeout_seconds}s; maximum timeout is "
        f"{config.max_timeout_seconds}s."
    )


def create_app(
    config: SandboxConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8003,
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
                else FileStoreConfig.from_env(config.data_dir)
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
        "workspace-slim",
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
        code: Annotated[str, Field(description="Python code to execute.")],
        timeout_seconds: Annotated[
            int,
            Field(description="Execution timeout in seconds."),
        ] = config.default_timeout_seconds,
        ctx: Context | None = None,
    ) -> CallToolResult:
        if not seen_call_ids.record(extract_call_id(ctx)):
            return text_result(
                "Repeated call_id: this code was already submitted and will not "
                "be executed twice.",
                is_error=True,
            )

        try:
            result = await mgr.run(session_id, code, timeout_seconds=timeout_seconds)
        except ExecutionKilledError as exc:
            return text_result(_format_killed_error(exc, config), is_error=True)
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
            "Inspect an image file in the workspace sandbox (relative paths are "
            "under /work). Large images are resized to at most 1568 px on the "
            "long side and re-encoded as PNG or JPEG."
        ),
        annotations=view_annotations,
    )
    async def view(
        session_id: Annotated[str, Field(description="Filled in by core.")],
        path: Annotated[
            str,
            Field(
                description="Path to the image file in the sandbox (relative to /work)."
            ),
        ],
    ) -> CallToolResult:
        try:
            res = await mgr.view_image(session_id, path, max_input_bytes=view_max_input)
        except ExecutionKilledError as exc:
            return text_result(_format_killed_error(exc, config), is_error=True)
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
                "Copy a staged file (by file_id) into the workspace sandbox. "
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
                Field(
                    description="Destination path in the sandbox (relative to /work)."
                ),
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
            if res.is_new:
                lines.append(
                    "note: new workspace started (no files from earlier runs exist in /work)"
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
                "Export a regular file from the workspace sandbox (relative paths "
                "are under /work) to the staging area and return its file_id."
            ),
            annotations=export_annotations,
        )
        async def export_tool(
            session_id: Annotated[str, Field(description="Filled in by core.")],
            path: Annotated[
                str,
                Field(description="Path to the file in the sandbox (relative to /work)."),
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
        await mgr.start()
        try:
            if store is not None:
                await store.start()
            try:
                async with serve_mcp(starlette):
                    yield
            finally:
                if store is not None:
                    await store.close()
        finally:
            await mgr.close()

    app.router.lifespan_context = lifespan
    if token or files_token:
        app = AuthMiddleware(app, token=token, files_token=files_token)
    return app, mgr


def main() -> None:
    try:
        config = SandboxConfig.from_env()
        host = os.environ.get("WORKSPACE_HOST", "127.0.0.1").strip() or "127.0.0.1"
        port = parse_port(default=8003)
        token = os.environ.get("WORKSPACE_TOKEN", "")
        files_token = os.environ.get("WORKSPACE_FILES_TOKEN", "")
        cache_size = parse_call_id_cache_size()
        file_store_config = FileStoreConfig.from_env(config.data_dir)
        launch.check_jail()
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
        print(f"workspace-slim startup error: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1) from None

    print(
        f"workspace-slim server: http://{host}:{port}/mcp data_dir={config.data_dir}"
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
