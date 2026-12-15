# Weftline

Weftline is a general-purpose agent runtime written in Rust. Core manages the agent loop, durable SQLite state, tool permissions, hook execution, and event streaming. Out-of-process plugins connect over WebSocket/JSON-RPC, tools run over MCP (HTTP), and models use any OpenAI-compatible API.

![Weftline Architecture](docs/assets/architecture.svg)

## Core Guarantees

- **Crash-safe resumption**: State transitions commit to SQLite before replying; restarting core resumes in-flight runs automatically.
- **Session isolation**: Each conversation belongs exclusively to the plugin that created it.
- **Tool allow-listing & parameter binding**: Agents only see configured tools; bound parameters (such as `core.session_id`) are injected by core and hidden from the model.
- **Hook gates & mutations**: `run.before` and `tool.before` hooks can inject context, modify arguments, block calls, or suspend runs for external approval.
- **Language-agnostic protocol**: Plugins only need WebSocket and JSON-RPC 2.0; tool-only integrations are standard MCP HTTP servers.

This is Protocol v1. See [v1 Scope](#v1-scope) for current boundaries.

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
| Plugin Protocol v1 specification | [docs/protocol.md](docs/protocol.md) · Interactive guide: [docs/protocol.html](docs/protocol.html) |
| Configuration reference (`weftline.yaml`) | [docs/configuration.md](docs/configuration.md) |
| Docker deployment, logging, and crash recovery | [docs/deployment.md](docs/deployment.md) |
| Manual verification and core test suite | [docs/testing.md](docs/testing.md) |

### Plugins

Documentation for bundled plugins (`cli`, `approval`, `workspace`, `workspace-slim`, `skills`, `context`, `browser`) and building custom plugins lives under [docs/plugin/](docs/plugin/README.md).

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
