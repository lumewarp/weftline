"""FastMCP streamable HTTP server for the workspace microVM plugin."""

from __future__ import annotations

import contextlib
import hmac
import os
import sys
from collections import OrderedDict
from collections.abc import AsyncIterator
from typing import Annotated, Any

import uvicorn
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import Field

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


class _BearerAuthMiddleware:
    def __init__(self, app: Any, token: str) -> None:
        self._app = app
        self._expected = f"Bearer {token}".encode("utf-8")

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        auth_value = b""
        for key, value in scope.get("headers", ()):
            if key.lower() == b"authorization":
                auth_value = value
                break
        if not hmac.compare_digest(auth_value, self._expected):
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"text/plain; charset=utf-8"),
                        (b"www-authenticate", b"Bearer"),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": b"Unauthorized\n"})
            return
        await self._app(scope, receive, send)


def build_tool_description(config: SandboxConfig) -> str:
    return (
        "Run a shell command in an isolated Linux microVM (working directory /work). "
        "Available environment: bash, Python 3.12 with pandas, scipy, matplotlib, and "
        "tabulate, plus git and ripgrep (rg). There is no network access. "
        "Files written under /work persist for later calls, but running processes and "
        "in-memory variables may not persist across calls. "
        "Pictures and plots cannot be shown to the user, so answer with text or tables. "
        f"Default timeout is {config.default_timeout_seconds}s; maximum timeout is "
        f"{config.max_timeout_seconds}s."
    )


def create_app(
    config: SandboxConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8001,
    token: str = "",
    call_id_cache_size: int = 4096,
    manager: SandboxManager | None = None,
) -> tuple[Any, SandboxManager]:
    mgr = manager if manager is not None else SandboxManager(config)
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

    annotations = ToolAnnotations(
        readOnlyHint=False,
        destructiveHint=True,
        idempotentHint=False,
        openWorldHint=False,
    )

    @mcp.tool(
        name="run",
        description=build_tool_description(config),
        annotations=annotations,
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

    app: Any = mcp.streamable_http_app()
    serve_mcp = app.router.lifespan_context

    # Not FastMCP's `lifespan`: that one runs once per client session. Not around
    # uvicorn either: after SIGTERM it ends the process before returning.
    @contextlib.asynccontextmanager
    async def lifespan(starlette: Any) -> AsyncIterator[None]:
        await mgr.start()
        try:
            async with serve_mcp(starlette):
                yield
        finally:
            await mgr.close()

    app.router.lifespan_context = lifespan
    if token:
        app = _BearerAuthMiddleware(app, token)
    return app, mgr


def main() -> None:
    try:
        config = SandboxConfig.from_env()
        host = os.environ.get("WORKSPACE_HOST", "127.0.0.1").strip() or "127.0.0.1"
        port = _parse_port()
        token = os.environ.get("WORKSPACE_TOKEN", "")
        cache_size = _parse_call_id_cache_size()
        check_kvm()
    except Exception as exc:
        print(f"workspace startup error: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1) from None

    app, _ = create_app(
        config,
        host=host,
        port=port,
        token=token,
        call_id_cache_size=cache_size,
    )
    print(
        f"workspace server: http://{host}:{port}/mcp image={config.image}",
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
