# Configuration Reference

A working example is provided in [examples/config/weftline.yaml](../examples/config/weftline.yaml). Plugin-specific environment variables are documented in the README of each [plugin](../plugins/README.md).

Core resolves the configuration file path in the following order:

1. `--config <path>`
2. `$WEFTLINE_CONFIG`
3. `./weftline.yaml` (current working directory)

Relative paths for `server.database` and `agents.<name>.prompt` are resolved relative to the directory containing the config file. Environment variable expansion (`${NAME}` and `${NAME:-default}`) applies to string values only; missing variables prevent startup. Unknown keys are rejected rather than silently ignored.

![weftline.yaml Configuration Graph](assets/config-map.svg)

## Validating Configuration

```bash
./target/release/weftline --check --config examples/config/weftline.yaml
echo $?
```

- **Success**: no output, exit code `0`.
- **Failure**: prints each error as `path: message`, exit code `2`:

```text
models.main.base_url: environment variable LLM_BASE_URL is not set
plugins.cli.token: must be at least 16 characters
```

All identifiers (model, plugin, tool server, and agent names) may only contain lowercase ASCII letters, digits, `_`, and `-`. The plugin name `core` is reserved. Every plugin token must be at least 16 characters and unique across plugins.

## `server`

| Key | Default | Description |
|---|---|---|
| `server.listen` | `127.0.0.1:8787` | `host:port`; port `0` binds an ephemeral free port |
| `server.database` | `weftline.sqlite` | SQLite database path, relative to the config directory |
| `server.cancel_grace` | `10s` | Grace period to wait for an in-flight tool when cancelling a run |
| `server.max_suspend` | `24h` | Upper bound for `expires_at` on suspended gate hooks |
| `server.max_message_bytes` | `1048576` | Maximum size of a single plugin WebSocket message (1 MiB) and the `POST /v1/runs` request body. `hook.read` pages stay below it; image uploads have their own 5 MiB limit |

## `models.<name>`

| Key | Default | Description |
|---|---|---|
| `base_url` | required | Endpoint base URL (e.g. `https://host/v1`); core appends `/chat/completions` |
| `api_key` | none | Sent as `Authorization: Bearer <api_key>` when set |
| `model` | required | Model identifier sent to the endpoint |
| `echo_reasoning` | `false` | Whether to pass `reasoning_content` back on subsequent turns of the same run |
| `vision` | `false` | Whether to forward images to the model: user images from the current input and history, and tool-returned images from the current run. Keep `false` for text-only models; user image input returns `invalid` while `false`, and stored user images are sent as text markers if it is turned off later |
| `idle_timeout` | `120s` | Maximum wait between consecutive streaming chunks |
| `total_timeout` | `15m` | Total deadline for a single LLM call including retries |
| `max_retries` | `3` | Retry count after the initial attempt; `0` disables retries |

## `plugins.<name>`

| Key | Default | Description |
|---|---|---|
| `token` | required | At least 16 characters, unique across all plugins |
| `allow` | `[]` | Allowed capabilities: `trigger`, `subscribe`, `hook:run.before`, `hook:tool.before`, and `hook:model.before` |
| `agents` | `[]` | Agents this plugin is permitted to trigger |
| `observe` | `[]` | Agents whose runs this plugin may observe with `origin: any`; also receives `session.reset` for sessions whose newest run uses the agent (with `run_id: null`) |
| `context` | `[]` | Namespaced context keys from other plugins visible to this plugin's hooks |

## `tools.<name>`

| Key | Default | Description |
|---|---|---|
| `url` | required | MCP HTTP/HTTPS endpoint |
| `token` | none | Bearer token sent to the MCP server |
| `timeout` | `60s` | Default per-call tool timeout |

## `agents.<name>`

| Key | Default | Description |
|---|---|---|
| `model` | required | Must match a key under `models` |
| `prompt` | required | Path to system prompt file, relative to the config directory. Models see tools as `server__tool` (e.g. `demo__lookup`); reference that name in prompts |
| `max_turns` | `20` | Maximum LLM turns per run |
| `history_runs` | `20` | Number of previous runs in the session sent as history (`0` disables history). With a `model.before` hook, older runs are dropped before the hook can read or replace them; use a high value |
| `max_tool_result_bytes` | `65536` | Maximum text size of a single tool result sent to the model (64 KiB) |
| `tools` | `{}` | Allow-listed tools for this agent (see below) |
| `hooks` | `[]` | Hook pipeline for this agent (see below) |

## `agents.<name>.tools.<server.tool>`

| Key | Default | Description |
|---|---|---|
| `replay` | `unsafe` | `safe`: re-run after crash; `unsafe`: mark result as `unknown` without re-running |
| `bind` | `{}` | Parameters injected by core (see syntax below) |
| `timeout` | none | Overrides `tools.<server>.timeout` |

### `bind` Syntax

```yaml
bind:
  session_id: core.session_id       # Value from core or plugin context; call fails if absent
  user_id: cli.user_id              # Value from a plugin's context namespace
  region: { value: us-west }        # Static constant value
  internal_flag: { omit: true }     # Omitted from the call and hidden from the model
```

Any parameter listed in `bind` is stripped from the schema shown to the model. Always list sensitive parameters in `bind`—even if the agent does not use them—so the model cannot supply them. `core.session_id` and `core.run_id` are the two core-provided context values.

## `agents.<name>.hooks[]`

| Key | Default | Description |
|---|---|---|
| `plugin` | required | Must match a key under `plugins` |
| `point` | required | `run.before`, `tool.before`, or `model.before` |
| `mode` | required | `mutate` or `gate`; `model.before` accepts only `mutate` (`gate` is rejected by config validation as reserved) |
| `match` | none | Tool list filter (valid for `tool.before` only; omit to match all tools; not allowed for `run.before` or `model.before`) |
| `timeout` | `5s` | Deadline for a single hook response. An offline `model.before` plugin delays each model call until this timeout; make it no longer than the plugin needs |
| `on_failure` | `gate` → `block`; `mutate` → `continue` | Action taken on hook timeout or error |
| `max_added_bytes` | `32768` | Maximum UTF-8 bytes a `run.before` hook may append (names and texts), or a `model.before` hook may return as replacement text (32 KiB) |

`model.before` runs in config order before each model call (and again with `reason: "too_long"` on a context-overflow retry), and supports only `mutate`. On a hook failure, `continue` skips that hook and leaves the conversation unchanged by it, while `block` fails the run with `blocked_by_hook`. Configuring a `model.before` hook grants that plugin read access to the session's conversation through `hook.read` while each hook call is open; configure only trusted plugins. See the `model.before` section of [protocol.md](protocol.md#modelbefore) for its data and replacement rules.

## `limits`

| Key | Default | Description |
|---|---|---|
| `llm.concurrency` | `8` | Global concurrent LLM calls |
| `llm.reserve` | `{}` | Per-agent reserved LLM slots; sum must not exceed `llm.concurrency` (if equal, every agent must have a reservation) |
| `queue.max` | `200` | Global maximum queued runs across all sessions |
| `per_context` | `[]` | Per-context-key concurrency and queue limits |
| `tools.<server>.concurrency` | none | Per-MCP-server concurrent tool calls (unlimited when unset) |

Each entry in `per_context` requires three fields: `key`, `running`, and `queued`, where `key` is a plugin context key (e.g. `cli.user_id`).
