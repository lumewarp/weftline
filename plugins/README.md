# Plugins

Every plugin lives in its own folder here, with a README that explains what it does, how to start it, and how to configure it. Core connects to them through the [plugin protocol](../docs/protocol.md) or, for tools, through standard MCP over HTTP. Core knows none of them by name: each is an example that you can replace.

| Plugin | Integration | Purpose |
|---|---|---|
| [`approval`](approval/README.md) | Hook (`tool.before`) | Asks a person in a terminal before a tool runs |
| [`browser`](browser/README.md) | Tool (MCP) | Per-session web browser backed by camofox |
| [`cli`](cli/README.md) | Trigger, Subscribe | Interactive terminal chat with steering, image attachments, and file upload and download |
| [`compact`](compact/README.md) | Hook (`model.before`), Trigger | Summarizes older conversation turns to keep long sessions short |
| [`context`](context/README.md) | Hook (`run.before`) | Adds `SOUL.md` and per-user `USER.md` before each run |
| [`demo_tools`](demo_tools/README.md) | Tool (MCP) | Sample tools `demo.lookup` and `demo.deploy` |
| [`skills`](skills/README.md) | Tool (MCP) | Read-only skill catalog with hot reload |
| [`workspace`](workspace/README.md) | Tool (MCP) | Linux sandbox: one KVM microVM per session |
| [`workspace-slim`](workspace-slim/README.md) | Tool (MCP) | Python sandbox that does not need KVM |

Three folders are not plugins: [`client`](client/README.md) is the Python client library, [`workspace_common`](workspace_common/README.md) is the code and documentation that both workspaces share, and `tests` holds the tests.

## Writing a Custom Plugin

![Plugin WebSocket Lifecycle](../docs/assets/plugin-flow.svg)

The reusable Python client in [plugins/client](client/README.md) handles WebSocket framing, JSON-RPC IDs, automatic reconnection, event subscriptions, and hook dispatch.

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

### 3. Run It

```bash
set -a; source .env; set +a
WEFTLINE_URL=ws://127.0.0.1:8787/plugin/v1 uv run plugins/hello/hello.py
```

### 4. Add a README

Every plugin folder has a `README.md`: what the plugin does, how to start it, its environment variables, and how to test it. Add the plugin to the table at the top of this page.

### Implementation Rules

- **Deduplicate events by `cursor`**: Persisted events are at-least-once and may replay on reconnect. Send `events.ack` only after processing completes.
- **Deduplicate hooks by `hook_id`**: `hook.call` is also at-least-once. Persist or cache decisions so replays return the same answer. The first `hook.resolve` wins; duplicates return `already_resolved`.
- **Treat `message.delta` as ephemeral**: Deltas have no `cursor`, are not persisted, and never replay. Rely on `message.completed` for authoritative text.
- **Subscription filters are immutable**: Call `events.unsubscribe` before re-subscribing with a different `filter` (otherwise core returns `conflict`).
- **`model.before` hooks**: Register `model.before` in `initialize` and request `hook:model.before` in `allow`. Reply `{ "action": "continue" }` or `{ "action": "modify", "data": { "replace_through": "<message_id>", "text": "…" } }`; while the call is open, `hook.read` pages the conversation. See [compact](compact/README.md) for a full example and [protocol §6](../docs/protocol.md#6-hook) for the rules.
- **Image inputs**: Upload with `POST /v1/blobs` and send `{ "type": "image", "blob_id": "…" }` parts in `input`; hooks and events show text markers only, never image bytes. See [protocol §4](../docs/protocol.md#4-trigger).
- **Event types**: Subscribers without a `types` filter also receive `model.completed`, `session.reset` (`run_id: null`), and `run.steered`; ignore unknown event types and allow a null `run_id`.

## Plugin Automated Tests

`test_knowledge_e2e.py` tests `skills` and `context` against the real debug binary (skipped if not built):

```bash
cargo build
for test in plugins cli_files skills context compact browser knowledge_e2e; do
  uv run plugins/tests/test_$test.py
done
```

The sandboxes have their own container tests; see [workspace](workspace/README.md#tests) and [workspace-slim](workspace-slim/README.md#tests).
