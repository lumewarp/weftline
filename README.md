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
| Hook gates, suspend and resume | What runs may differ from what was approved, or an approval is lost on restart |
| Session ownership, ordering and limits | Conversations leak into each other, or two runs race in one session |
| Event log | Plugins cannot catch up on what they missed |

Everything else is a plugin: a separate process, in any language. It uses one or more of these:

| Interface | A plugin uses it to | Transport |
|---|---|---|
| **Trigger** | Start or cancel a run | WebSocket / JSON-RPC, or one HTTP request |
| **Subscribe** | Follow events and streamed text | WebSocket / JSON-RPC |
| **Hook** | Add context, change arguments, block, or wait for a person | WebSocket / JSON-RPC |
| **Tool** | Give the agent something to do | MCP over HTTP |

The chat CLI, approval prompt, personality and user notes, skills, sandboxes, and web browser in [plugins/](plugins) are all built this way. They are working examples and can each be replaced; none of them gets special treatment from core.

## Core Guarantees

- **Runs survive crashes.** State is committed to SQLite before core replies. After a restart, unfinished runs continue on their own.
- **Unsafe actions are never repeated.** A tool call is recorded before it is sent. If core dies before the result arrives, an `unsafe` tool is not called again; the model is told that the outcome is unknown.
- **What is approved is what runs.** Arguments are frozen before a gate sees them, and a suspended run waits in SQLite, not in memory.
- **The model sees only what you list.** Bound parameters such as `core.session_id` are filled in by core and hidden from the model.
- **Sessions are isolated.** A conversation belongs to the plugin that created it.

## Where the Kernel Falls Short

Some harness features still cannot be built fully as plugins. These are gaps in the interface:

- **Nothing can act before each model call.** `model.before` is reserved. A plugin cannot shorten a long run while it is going on, or stop it at a spending limit.
- **Token usage is only logged.** No event carries it, so a plugin cannot count what a run costs.
- **History can be replaced only in part.** With `history_runs: 0`, a plugin can keep its own history and add a summary in `run.before`. It arrives as plain text in the user message, not as separate messages, and no event reports a `session.reset`. Otherwise core sends the last `history_runs` runs and halves them if the model reports an overflow.
- **A running run cannot be steered.** `when_busy: "steer"` is reserved.
- **User input is text only.** Attachments through `/v1/blobs` are reserved.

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
WORKSPACE_TOKEN=$(openssl rand -hex 24)
WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)
CAMOFOX_API_KEY=$(openssl rand -hex 24)
EOF
```

- `LLM_BASE_URL` must include the version prefix (core appends `/chat/completions`).
- If your endpoint does not require a key, set `LLM_API_KEY` to any non-empty string.
- Plugin tokens must be unique and at least 16 characters.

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

In the CLI, `/reset` clears session history, `/quit` exits, and `Ctrl-C` cancels an active run. Optional plugins not started in this quick start do not block core.

## Documentation

### Core

| Topic | Document |
|---|---|
| Plugin Protocol v1 specification | [docs/protocol.md](docs/protocol.md) |
| Configuration reference (`weftline.yaml`) | [docs/configuration.md](docs/configuration.md) |
| Docker deployment, logging, and crash recovery | [docs/deployment.md](docs/deployment.md) |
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
- Text user inputs (MCP tool-returned images are supported when `vision: true` is enabled on the model).
- Events and tool images are retained indefinitely in SQLite (no automatic pruning in v1).
- Core internals (agent loop, LLM provider, storage backend) are extended in Rust rather than via plugins.

See [docs/protocol.md](docs/protocol.md#12-out-of-scope-for-v1) for protocol-level boundaries.

## License

[MIT](LICENSE)
