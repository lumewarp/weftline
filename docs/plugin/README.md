# Plugins

Weftline core exposes a language-agnostic WebSocket/JSON-RPC protocol ([protocol.md](../protocol.md)) and connects to standard MCP tool servers over HTTP. The repository ships a set of ready-to-use Python plugins under [plugins/](../../plugins) alongside a reusable client library.

## Bundled Plugins

| Plugin | Integration | Purpose | Guide |
|---|---|---|---|
| `plugins/cli` | Trigger, Subscribe | Interactive terminal chat and `/upload` & `/download` | [README](../../README.md#quick-start) · [workspace.md](workspace.md) |
| `plugins/approval` | Hook (`tool.before`), Subscribe | Terminal-based human approval gate | [README](../../README.md#quick-start) · [testing.md](../testing.md) |
| `plugins/demo_tools` | Tool (MCP) | Sample tools (`demo.lookup`, `demo.deploy`) | [README](../../README.md#quick-start) |
| `plugins/workspace` | Tool (MCP) | Per-session KVM microVM sandbox | [workspace.md](workspace.md) · [sandbox.md](sandbox.md) |
| `plugins/workspace-slim` | Tool (MCP) | Non-KVM Python sandbox (Deno + Pyodide + Landlock + seccomp) | [workspace.md](workspace.md) · [sandbox.md](sandbox.md) |
| `plugins/skills` | Tool (MCP) | Read-only skill catalog (`skills.view`) with hot-reload | [skills-and-context.md](skills-and-context.md) |
| `plugins/context` | Hook (`run.before`) | Injects `SOUL.md` and per-user `USER.md` before each run | [skills-and-context.md](skills-and-context.md) |
| `plugins/browser` | Tool (MCP) | Per-session web browser backed by camofox | [browser.md](browser.md) |
| `plugins/client` | Library | Reusable Python WebSocket/JSON-RPC client (`weftline-plugin`) | Below |

## Writing a Custom Plugin

![Plugin WebSocket Lifecycle](../assets/plugin-flow.svg)

The reusable Python client in [plugins/client](../../plugins/client) handles WebSocket framing, JSON-RPC IDs, automatic reconnection, event subscriptions, and hook dispatch.

### 1. Register the Plugin in `weftline.yaml`

Add an entry under `plugins`:

```yaml
plugins:
  hello:
    token: ${HELLO_PLUGIN_TOKEN}
    allow: [trigger, subscribe]
    agents: [assistant]
```

Generate a token, reload `.env`, and restart core:

```bash
echo "HELLO_PLUGIN_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

### 2. Create `plugins/hello/hello.py`

In-repo plugins use a `uv` inline script header referencing `../client`. For external plugins, copy `weftline_plugin.py` alongside your script.

```python
#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["weftline-plugin"]
#
# [tool.uv.sources]
# weftline-plugin = { path = "../client", editable = true }
# ///
import asyncio
import os
from weftline_plugin import WeftlineClient

seen = -1
REQUEST_ID = os.urandom(8).hex()  # Idempotent across reconnects


async def main():
    async def on_event(e):
        global seen
        if e["cursor"] <= seen:
            return
        seen = e["cursor"]
        if e["type"] == "message.completed":
            print(e["data"]["text"])
        await client.ack("hello", seen)
        if e["type"] == "run.completed":
            await client.close()

    async def on_ready():
        await client.request(
            "run.start",
            {
                "agent": "assistant",
                "session": "hello",
                "request_id": REQUEST_ID,
                "input": [{"type": "text", "text": "Hello!"}],
            },
        )

    client = WeftlineClient(
        os.environ["WEFTLINE_URL"],
        os.environ["HELLO_PLUGIN_TOKEN"],
        "hello/0.1.0",
        on_event=on_event,
        on_ready=on_ready,
    )
    await client.subscribe(
        "hello",
        {"origin": "self", "types": ["message.completed", "run.completed"]},
    )
    await client.run()


asyncio.run(main())
```

### 3. Run

```bash
set -a; source .env; set +a
WEFTLINE_URL=ws://127.0.0.1:8787/plugin/v1 uv run plugins/hello/hello.py
```

### Implementation Rules

- **Deduplicate events by `cursor`**: Persisted events are at-least-once and may replay on reconnect. Send `events.ack` only after processing completes.
- **Deduplicate hooks by `hook_id`**: `hook.call` is also at-least-once. Persist or cache decisions so replays return the same answer. The first `hook.resolve` wins; duplicates return `already_resolved`.
- **Treat `message.delta` as ephemeral**: Deltas have no `cursor`, are not persisted, and never replay. Rely on `message.completed` for authoritative text.
- **Subscription filters are immutable**: Call `events.unsubscribe` before re-subscribing with a different `filter` (otherwise core returns `conflict`).

## Plugin Automated Tests

`test_knowledge_e2e.py` tests `skills` and `context` against the real debug binary (skipped if not built):

```bash
cargo build
for test in plugins cli_files skills context browser knowledge_e2e; do
  uv run plugins/tests/test_$test.py
done
```

For sandbox container tests, see [workspace.md](workspace.md#automated-tests).
