#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["mcp>=1.30,<2"]
# ///
"""Demo MCP tools for examples/config/weftline.yaml.

    uv run plugins/demo_tools/demo_tools.py

Listens on http://127.0.0.1:8000/mcp (override the port with DEMO_PORT).
`lookup` only reads made-up service state. `deploy` changes that in-memory
state and prints one line per execution.
"""

from __future__ import annotations

import json
import os
import sys
import threading

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

_lock = threading.Lock()
_deploys = 0
_services = {
    "api": {"state": "running", "version": "v1.4.2", "replicas": 3, "health": "ok"},
    "web": {"state": "running", "version": "v6.0.1", "replicas": 2, "health": "ok"},
    "billing": {
        "state": "degraded",
        "version": "v3.2.0",
        "replicas": 1,
        "health": "slow",
    },
}

READ_ONLY = ToolAnnotations(
    readOnlyHint=True, destructiveHint=False, idempotentHint=True
)
CHANGES_STATE = ToolAnnotations(
    readOnlyHint=False, destructiveHint=True, idempotentHint=False
)

mcp = FastMCP(
    "demo",
    host="127.0.0.1",
    port=int(os.environ.get("DEMO_PORT", "8000")),
    streamable_http_path="/mcp",
    log_level="WARNING",
)


@mcp.tool(name="lookup", annotations=READ_ONLY)
def lookup(service: str) -> str:
    """Return the made-up current state of a service."""
    with _lock:
        state = _services.get(service)
        result = {"service": service, "state": "unknown"}
        if state is not None:
            result.update(state)
        else:
            result["hint"] = "known services: " + ", ".join(sorted(_services))
        return json.dumps(result, ensure_ascii=False, sort_keys=True)


@mcp.tool(name="deploy", annotations=CHANGES_STATE)
def deploy(service: str, version: str = "next") -> str:
    """Change the made-up state of a service and report the run number."""
    global _deploys
    with _lock:
        _deploys += 1
        run = _deploys
        state = _services.setdefault(
            service,
            {"state": "running", "version": version, "replicas": 1, "health": "ok"},
        )
        state["state"] = "running"
        state["version"] = version
        snapshot = {"service": service, "runs": run, **state}
    print(f"deploy #{run}: service={service} version={version}", flush=True)
    return json.dumps(snapshot, ensure_ascii=False, sort_keys=True)


def main() -> None:
    print(
        f"demo tools: http://127.0.0.1:{mcp.settings.port}/mcp",
        file=sys.stderr,
        flush=True,
    )
    mcp.run(transport="streamable-http")


if __name__ == "__main__":
    main()
