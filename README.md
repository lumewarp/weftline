# Weftline

**Weftline is the kernel of an agent harness: everything that can be removed has been removed, and what is left is what breaks when you take it out.**

A harness is everything around the model: the loop, tools, permissions, memory, sandbox, approvals, chat UI. Most of that is a matter of taste and can live outside. Weftline keeps the part that cannot, as one Rust binary with one SQLite file, and gives the rest four ways to plug in.

![Weftline Architecture](docs/assets/architecture.svg)

## What Is in Core, and What Is Not

One question decides: **can this be built outside core without breaking a guarantee?** If it can, it does not belong in core.

| In core | What breaks without it |
|---|---|
| Agent loop and durable state | A crash loses a run, or repeats an action that already happened |
| Tool allow-list and parameter binding | The model can reach tools, or pose as sessions, that it should not |
| Hook gates, history replacement, suspend and resume | What runs may differ from what was approved, a replacement is lost or applied twice, or an approval is lost on restart |
| Session ownership, ordering and limits | Conversations leak into each other, or two runs race in one session |
| Event log | Plugins cannot catch up on what they missed |

Everything else is a plugin: a separate process, in any language. It uses one or more of these:

| Interface | A plugin uses it to | Transport |
|---|---|---|
| **Trigger** | Start, steer, or cancel a run; reset a session | WebSocket / JSON-RPC, or one HTTP request |
| **Subscribe** | Follow events and streamed text | WebSocket / JSON-RPC |
| **Hook** | Add context, replace earlier conversation, change arguments, block, or wait for a person | WebSocket / JSON-RPC |
| **Tool** | Give the agent something to do | MCP over HTTP |

The chat CLI, approval prompt, personality and user notes, conversation compaction, skills, sandboxes, and web browser in [plugins/](plugins) are all built this way. They are working examples and can each be replaced; none of them gets special treatment from core.

## Core Guarantees

- **Runs survive crashes.** State is committed to SQLite before core replies. After a restart, unfinished runs continue on their own.
- **Unsafe actions are never repeated.** A tool call is recorded before it is sent. If core dies before the result arrives, an `unsafe` tool is not called again; the model is told that the outcome is unknown.
- **What is approved is what runs.** Arguments are frozen before a gate sees them, and a suspended run waits in SQLite, not in memory.
- **History changes are atomic.** A stored `model.before` replacement commits with the hook's answer and never changes stored turns or events.
- **Steered messages are delivered once or kept.** An accepted steered message is delivered to one turn once, or stays in session history.
- **Image bytes stay out of events, hooks, and logs.** For image data, events, hooks, and logs carry only ids, MIME types, sizes, and text markers.
- **The model sees only what you list.** Bound parameters such as `core.session_id` are filled in by core and hidden from the model.
- **Sessions are isolated.** A conversation belongs to the plugin that created it. Another plugin can read it only if you configure it as a `model.before` hook on that agent.

## Where the Kernel Falls Short

A few limits remain in v1 that no plugin can work around:

- **Spending limits have no pre-call gate.** `model.before` can only mutate the conversation, not block a model call. A plugin can count token usage from `model.completed` and cancel the run, but only after the call has completed.
- **Steering only joins a matching active run.** `when_busy: "steer"` works only for a `running`, `suspended`, or `resuming` run of the same agent and context, and not for an agent with a `run.before` gate hook; otherwise core queues a new run.
- **Input is text and images, not audio or video.** User images work through `POST /v1/blobs` and `vision: true`; real-time audio and video streaming are out of scope.
- **Core internals are not plugin-replaceable.** The agent loop, LLM provider, and storage backend are extended in Rust.
- **One core per database.** Multi-replica core sharing a single SQLite database is out of scope.
- **Events are never pruned automatically.** Events, tool images, and used image blobs stay in SQLite in v1; unused uploaded blobs expire after one hour.

This is Protocol v1. See [v1 Scope](#v1-scope) for the other limits.

## Quick Start

### Prerequisites

- **Rust 1.99+**
- **[`uv`](https://docs.astral.sh/uv/)** (for running the sample Python plugins)
- **An OpenAI-compatible LLM endpoint** supporting streaming (SSE) and tool calls

### 1. Build Core

```bash
cargo build --release
```

### 2. Create `.env`

From the repository root, create `.env` and fill in your LLM endpoint:

```bash
cat > .env <<EOF
LLM_BASE_URL=https://your-endpoint/v1
LLM_API_KEY=sk-your-key
LLM_DEFAULT_MODEL=your-model
CLI_PLUGIN_TOKEN=$(openssl rand -hex 24)
APPROVAL_PLUGIN_TOKEN=$(openssl rand -hex 24)
CONTEXT_PLUGIN_TOKEN=$(openssl rand -hex 24)
COMPACT_PLUGIN_TOKEN=$(openssl rand -hex 24)
WORKSPACE_TOKEN=$(openssl rand -hex 24)
WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)
CAMOFOX_API_KEY=$(openssl rand -hex 24)
EOF
```

- `LLM_BASE_URL` must include the version prefix (core appends `/chat/completions`).
- If your endpoint does not require a key, set `LLM_API_KEY` to any non-empty string.
- Plugin tokens must be unique and at least 16 characters. `COMPACT_PLUGIN_TOKEN` is only needed when you enable the commented `compact` plugin in `examples/config/weftline.yaml`.

Load `.env` in each terminal before starting processes:

```bash
set -a; source .env; set +a
```

Validate the configuration (exits `0` with no output on success):

```bash
./target/release/weftline --check --config examples/config/weftline.yaml
```

### 3. Start Core and Sample Plugins

Open four terminals (with `.env` loaded):

```bash
# Terminal 1 — sample MCP tool server
uv run plugins/demo_tools/demo_tools.py

# Terminal 2 — Weftline core
./target/release/weftline --config examples/config/weftline.yaml

# Terminal 3 — approval gate plugin
uv run plugins/approval/approval.py

# Terminal 4 — interactive CLI plugin
uv run plugins/cli/cli_chat.py --agent assistant
```

Inside [Herdr](https://herdr.dev), one command starts all of this plus a workspace, skills, context, and a web browser in a new tab (needs Docker and `jq`):

```bash
make up            # workspace-slim; `make up WS=vm` uses the KVM microVM
make down          # stops everything and closes the tab
```

`make` lists the other targets, such as `make core` for a single service.

Once core logs `listening on http://127.0.0.1:8787` and the CLI shows `>`, try:

- `Check the status of billing` — invokes `demo.lookup`
- `deploy web v9` — pauses at `[waiting for approval]`; enter `y` in Terminal 3 to execute

Lines typed while a run is active are sent with `when_busy: "steer"` and join that run. In the CLI, `/reset` clears session history, `/image <path>` uploads an image and attaches it to the next message (the model needs `vision: true`), `/quit` exits, and `Ctrl-C` cancels an active run. Optional plugins not started in this quick start do not block core; to try conversation compaction, uncomment the compact example in `examples/config/weftline.yaml` and run `uv run plugins/compact/compact.py` (see [plugins/compact/README.md](plugins/compact/README.md)).

## Documentation

### Core

| Topic | Document |
|---|---|
| Plugin Protocol v1 specification | [docs/protocol.md](docs/protocol.md) |
| Configuration reference (`weftline.yaml`) | [docs/configuration.md](docs/configuration.md) |
| Docker deployment, upgrading, logging, and crash recovery | [docs/deployment.md](docs/deployment.md) |
| Manual verification and core test suite | [docs/testing.md](docs/testing.md) |

### Plugins

Every plugin has its own folder and README under [plugins/](plugins/README.md), which also explains how to write one.

## Development

```bash
cargo test --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

## v1 Scope

- Single-writer SQLite deployment (one core replica per database).
- Text and image user inputs (PNG, JPEG, and WebP up to 5 MiB each; at most 10 images and 12 MiB per model request). MCP tool-returned images are supported when `vision: true` is enabled on the model.
- Events, tool images, and used uploaded image blobs are retained indefinitely in SQLite (no automatic pruning in v1); unused uploaded blobs expire after one hour.
- Core internals (agent loop, LLM provider, storage backend) are extended in Rust rather than via plugins.

See [docs/protocol.md](docs/protocol.md#12-out-of-scope-for-v1) for protocol-level boundaries.

## License

[MIT](LICENSE)
