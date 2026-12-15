# Weftline Plugin Protocol v1

> Status: Implemented specification. Features marked **Reserved** are not enabled in v1; using them returns `invalid` rather than silently falling back.

Weftline core is the kernel of an agent harness. It keeps only what cannot be moved out without breaking a guarantee: the agent loop, durable state, tool permissions, scheduling, and the event log. Everything else is a plugin. Plugins connect out-of-process over WebSocket/JSON-RPC and MCP.

## 1. Four Integration Points

![Weftline Architecture](assets/architecture.svg)

| Point | Direction | Purpose | Protocol |
|---|---|---|---|
| **Trigger** | plugin → core | Start, inspect, or cancel a run; reset a session | This protocol |
| **Subscribe** | core → plugin | Receive durable events and streaming deltas | This protocol |
| **Hook** | core ⇄ plugin | Inject context, modify arguments, block, or suspend for approval | This protocol |
| **Tool** | core → tool server | Execute actions on behalf of the agent | **MCP** (standard HTTP) |

A plugin may use any subset of these points. A tool-only integration is a standard MCP server and does not need to implement this protocol at all.

## 2. Core Concepts

| Term | Definition |
|---|---|
| **Agent** | A configured profile: system prompt, model, allow-listed tools, and hooks. |
| **Session** | A continuous conversation with isolated history. At most one run executes per session at any time. |
| **Run** | A single request-to-completion lifecycle, potentially spanning multiple LLM turns and tool calls. |
| **Context** | Trusted key-value metadata attached to a run (e.g. `cli.user_id`). Hidden from the model unless explicitly bound or injected. |
| **Event** | An immutable record persisted to SQLite. |

## 3. Connection & Handshake

Plugins connect outbound to core, so plugins do not need to expose a listening port:

```text
GET /plugin/v1    (WebSocket)
Authorization: Bearer <plugin token>
```

Messages use JSON-RPC 2.0 (the same framing as MCP). Examples below omit `"jsonrpc": "2.0"` and `"id"`.

Each plugin has its own unique token. **Plugin identity is derived solely from the token**; plugins cannot self-declare their name, namespace, or permissions.

### Handshake

The first request sent over a WebSocket connection must be `initialize`:

```json
{
  "method": "initialize",
  "params": {
    "versions": [1],
    "hooks": ["tool.before"],
    "software": "approval/0.1.0"
  }
}
```

Response:

```json
{
  "result": {
    "version": 1,
    "plugin": "approval",
    "agents": [],
    "observe": ["assistant"],
    "permissions": ["subscribe", "hook:tool.before"]
  }
}
```

- Invalid tokens fail the WebSocket upgrade with HTTP `401`.
- If no protocol version overlaps, or the plugin requests an unauthorized hook, core returns an error and closes the connection.
- The handshake must complete within 10 seconds of connecting. Omit `hooks` when no hooks are registered.

### Connection Rules

- Core processes requests on a single connection **in arrival order**, guaranteeing that earlier `run.start` calls are enqueued first. Both sides may still have multiple requests in flight concurrently.
- Multiple connections may share the same token. Ownership of a given subscription name or hook point belongs to the **most recently registered connection**; the previous connection receives a `superseded` notification with `params: { "subscription": "…" }` or `{ "hook": "tool.before" }`. Only that item is handed over, enabling zero-downtime rolling restarts.
- Core may send requests before the `initialize` response arrives, and events may arrive before a `run.start` response. Plugins must handle incoming messages while awaiting responses.
- Return `-32601` for unknown requests (with `id`); ignore unknown notifications.
- Core sends a WebSocket ping every 30 seconds and closes connections with no response for 90 seconds.
- If a configured hook is not registered by any active connection, core treats that hook plugin as offline.
- JSON-RPC batches are not supported.

### One-Shot HTTP Trigger

Stateless callers do not need a WebSocket connection. Send an HTTP request with the same Bearer token to `POST /v1/runs`, using the exact same JSON body as `run.start` `params`.

## 4. Trigger

### `run.start`

```json
{
  "method": "run.start",
  "params": {
    "agent": "assistant",
    "session": "default",
    "request_id": "req-9001",
    "input": [{ "type": "text", "text": "Check the status of billing" }],
    "context": { "user_id": "alice" },
    "metadata": { "client_turn": "1" },
    "when_busy": "queue"
  }
}
```

```json
{ "result": { "run_id": "run_01", "status": "queued", "duplicate": false } }
```

Core **commits to SQLite before replying**. Receiving a response guarantees the run will not be lost.

| Field | Rules |
|---|---|
| `session` | Automatically prefixed with `<plugin>/` (e.g. `cli/default`). Omit to create a fresh session per run. |
| `request_id` | Required, unique per plugin. Resending returns the original run with `"duplicate": true`. Same ID with different payload returns `conflict`. |
| `input` | Always treated as **untrusted** content. Currently supports `text` entries. |
| `context` | Automatically namespaced as `<plugin>.<key>` (e.g. `cli.user_id`). Plugins cannot write to other namespaces. Values must be strings, integers, or booleans (no `null`, floats, or nested objects). |
| `metadata` | Attached verbatim to durable events for the originating plugin only. Not present on `message.delta` (correlate via `run_id`). Invisible to the model and other plugins. |
| `when_busy` | `queue` (default): enqueue behind active run. `reject`: return `busy`. `steer` (inject into active run): **Reserved**. |

Validation order is fixed: **schema & permissions → `request_id` → `busy` → queue capacity**. Retrying an already-accepted `request_id` always returns the original run even when the session or queue is busy. Rejected requests do not consume `request_id`.

`POST /v1/runs` HTTP status mapping: created `201`, duplicate `200`, `invalid` `400`, `unauthorized` `401`, `forbidden` `403`, `not_found` `404`, `conflict`/`busy` `409`, `overloaded` `429`.

`context` is scoped to a **run**, not a session, because different users may participate in the same session.

> **Shared sessions**: Previous messages remain in session history and can influence later runs. `bind` guarantees parameter authenticity, but does not isolate conversational history. Use distinct sessions whenever users must be isolated from one another.

### Session Isolation

Sessions belong strictly to the plugin that created them. No configuration option relaxes this boundary:

- A plugin can only continue, query, or cancel **its own** sessions and runs. Accessing another plugin's session or run returns `not_found` without confirming existence.
- Separate sessions within the same plugin share neither history nor context.
- The model cannot see other sessions; core provides no cross-session search or merge APIs.

### Other Trigger Methods

| Method | Behavior |
|---|---|
| `run.cancel { run_id }` | Cancels the run and returns `{ run_id, status }`. Terminal runs are unchanged. |
| `run.get { run_id }` | Returns current run status and final result. |
| `session.reset { session }` | Starts a fresh history boundary for future runs; returns `{}`. Returns `busy` if a run is active. |

Always pass the unprefixed `session` name (without `<plugin>/`).

Cancelling a `queued` or `suspended` run takes effect immediately. Cancelling a `running` run transitions it to `cancelling`: core signals the LLM and active tool to stop and waits until the tool exits or `server.cancel_grace` (default `10s`) elapses. No subsequent run in that session starts until cancellation completes.

### Conversation History

Core sends the last `history_runs` runs of the session (default `20`) as whole runs. Every tool call has a matching tool result (including blocked, cancelled, or unknown calls). Oversized tool text is truncated to `max_tool_result_bytes` with a notice.

When `vision: true` is enabled on the model, images returned by tools in the **current run** are attached in a `user` message following that turn's tool results (up to 10 images and 12 MiB total per request; newest retained on overflow). Images from prior runs are not re-sent—only their text markers remain.

If the model reports context-length overflow, core halves the history window and retries down to zero history before failing with `context_too_long`.

### User-Uploaded Inputs (Reserved)

Direct image/file attachments on user inputs are reserved for a future `POST /v1/blobs` upload endpoint scoped to the uploading plugin. Core never fetches arbitrary URLs supplied by plugins. Tool-returned images over MCP are already supported (see [Section 7](#7-tool)).

## 5. Subscribe

```json
{
  "method": "events.subscribe",
  "params": {
    "name": "replies",
    "filter": { "origin": "self", "types": ["run.*", "message.*", "tool.*"] }
  }
}
```

Core delivers matching events as JSON-RPC notifications:

```json
{
  "method": "event",
  "params": {
    "subscription": "replies",
    "cursor": 1042,
    "type": "message.completed",
    "time": "2026-12-12T04:00:00Z",
    "agent": "assistant",
    "session": "cli/default",
    "run_id": "run_01",
    "metadata": { "client_turn": "1" },
    "data": { "text": "Billing is currently degraded (1 replica, v3.2.0)." }
  }
}
```

`filter` supports `origin` (`self` or `any`), `agents`, and `types`. By default, plugins only receive events for their own runs. Observing runs triggered by other plugins requires listing those agents in `plugins.<name>.observe`—this grants **read-only event access** and does not allow continuing the session.

Observed events from other plugins strip `metadata`, `context`, `bind` parameters, and hook-injected text. Observers see output messages, model-supplied tool arguments, and tool outcomes. On a plugin's own runs, `tool.started` reflects the actual executed arguments (including `mutate` hook changes).

> **Tool outputs are visible to the model and observers verbatim.** Tool servers receive `bind` values; do not echo secrets or sensitive bound parameters in tool output. Tool-returned images are never included in events—subscribers see text markers such as `[image image/png]` or `[image … omitted]`.

### Delivery Guarantees

- Subscriptions are identified by `(plugin, name)` and persist their cursor in core. Re-subscribing with a different `filter` returns `conflict`; call `events.unsubscribe { name }` first to change filters.
- Send `events.ack { "name": "replies", "cursor": 1042 }` after processing. This acknowledges all events up to and including `1042`. Older acks are ignored; acking beyond what was sent on **this connection** returns `invalid`.
- `events.subscribe` returns `{ name, cursor }`. `events.ack` and `events.unsubscribe` return `{}`.
- On reconnect, delivery resumes at `last_ack + 1`. **Events are delivered at-least-once**; plugins must deduplicate using `cursor`.
- Events within a session are strictly ordered.
- New subscriptions start at the current tail by default; pass `"from": "earliest"` to replay from the oldest retained event.

### Event Types

| Type | Notes |
|---|---|
| `run.queued`, `run.started` | Run accepted / execution started |
| `run.suspended`, `run.resumed` | Suspended by a gate hook / resumed after resolution |
| `run.completed`, `run.failed`, `run.cancelled` | Terminal events (exactly one per run) |
| `message.delta` | Streaming text chunk. **Not persisted, no `cursor`, never replayed.** Sent only after caught-up replay finishes. |
| `message.completed` | Authoritative full message; supersedes deltas with the same `message_id`. After a core restart, core re-queries the LLM with a new `message_id` and prior partial deltas never complete. |
| `tool.started` | Committed to SQLite immediately before calling MCP |
| `tool.completed` | `outcome` is `ok`, `error`, `blocked`, `cancelled`, or `unknown` |

Every `tool.started` is paired with a `tool.completed` prior to the terminal run event. If a run is cancelled or fails while a tool is unresolved, it closes with `unknown`.

### Event `data` Payloads

| Type | Fields |
|---|---|
| `run.suspended` | `hook_id`, `expires_at` |
| `run.completed` | `text` (final assistant message, may be `null`) |
| `run.failed` | `code`, `message` |
| `message.*` | `message_id`, `turn`, `text` (`delta` contains incremental text only) |
| `tool.started` | `call_id`, `turn`, `tool`, `arguments` |
| `tool.completed` | `call_id`, `turn`, `tool`, `outcome`, `text` (text markers only; no image bytes) |

`run.failed` `code` values: `blocked_by_hook`, `max_turns`, `context_too_long`, `llm_error`, `internal`. No events are emitted for a run after its terminal event.

## 6. Hook

Hooks pause execution to inspect, modify, or gate critical transitions:

| Hook Point | Typical Use |
|---|---|
| `run.before` | Inject instructions/background, enforce quotas |
| `model.before` (**Reserved**) | Per-turn spend caps |
| `tool.before` | Approval gates, argument validation |

For passive observation (logging, metrics, notifications), use **Subscribe** instead of hooks.

### Execution Modes

| Mode | Capabilities | Order | Default `on_failure` |
|---|---|---|---|
| `mutate` | Modify or append content | Runs first, in config order | `continue` (skip hook) |
| `gate` | Allow, block, or suspend (**cannot modify**) | Runs after all `mutate` hooks | `block` (deny action) |

Core persists and freezes the payload before invoking the first `gate` hook, guaranteeing that **what is approved is exactly what executes**. Gate hooks run sequentially and stop at the first `block`.

In `tool.before`, a `mutate` hook may only return `{ "arguments": { … } }` and must not touch any `bind` parameter (attempting to do so counts as a hook failure).

### `hook.call` Request & Responses

```json
{
  "method": "hook.call",
  "params": {
    "hook_id": "hook_77",
    "point": "tool.before",
    "mode": "gate",
    "agent": "assistant",
    "run_id": "run_02",
    "session": "cli/default",
    "context": {},
    "timeout_ms": 5000,
    "data": {
      "tool": "demo.deploy",
      "arguments": { "service": "web", "version": "v9" },
      "bound": {}
    }
  }
}
```

`bound` contains core-injected parameters (read-only to the hook). `context` contains only namespaces authorized for this plugin. For `run.before`, `data` contains `{ "input": […] }` (and any prior injected text for gate hooks).

| Response | Valid Mode | Effect |
|---|---|---|
| `{ "action": "continue" }` | both | Proceed |
| `{ "action": "modify", "data": { } }` | `mutate` | Replace with modified payload |
| `{ "action": "block", "reason": "…" }` | `gate` | Deny. In `tool.before`, the reason is returned to the model and the run continues; in `run.before`, the run fails with `blocked_by_hook`. |
| `{ "action": "suspend", "expires_at": "…" }` | `gate` | Pause until `hook.resolve` or RFC 3339 `expires_at`. |

`timeout_ms` applies only to the initial response. Once `suspend` is returned, the deadline is governed by `expires_at`.

### `run.before` Injections

A `run.before` `mutate` hook can inject text into the run:

```json
{
  "action": "modify",
  "data": {
    "instructions": [{ "name": "soul", "text": "Be concise and direct." }],
    "background": [{ "name": "user", "text": "User is Alice; prefers Python." }]
  }
}
```

| Field | Semantics |
|---|---|
| `instructions` | Persona and behavioral guidelines, placed after the agent's system `prompt` |
| `background` | Reference material treated as context rather than system directives |

- Hooks may only append text—they cannot alter the agent's `prompt`, model, tool allow-list, `bind` rules, or limits.
- Injected content is persisted in the event log so restarts reuse the exact same snapshot.
- Exceeding `max_added_bytes` (default 32 KiB) fails the hook.

### Context Visibility

Hooks see only their own plugin's context namespace by default. To read keys from another plugin, explicitly list them in `plugins.<name>.context`.

### Suspension & `hook.resolve`

A suspended run is stored in SQLite and consumes no active compute or concurrency slots. It survives restarts of both core and plugins. The same plugin resolves it later:

```json
{
  "method": "hook.resolve",
  "params": { "hook_id": "hook_77", "action": "continue", "by": "cli:alice" }
}
```

- Returns `{}` on success.
- `action` must be `continue` or `block`. The first resolution wins; subsequent calls return `already_resolved`.
- Passing `expires_at` resolves as `block` (including expirations that occurred while core was down). `expires_at` cannot exceed `server.max_suspend` (default `24h`).
- `hook.resolve` may arrive before the `suspend` response is processed and is still honored.
- `by` is recorded for auditing; **authorizing the approver is the plugin's responsibility**.

### Retries & Offline Hooks

- `hook.call` is delivered **at-least-once** with the same `hook_id` across restarts and reconnects. Plugins must deduplicate on `hook_id`.
- If a hook plugin is offline or disconnects mid-call, core waits for reconnect and retries until `timeout` expires, then applies `on_failure`.

## 7. Tool

All tools use standard MCP over HTTP. Core enforces the following layer on top:

- **Strict allow-listing**: Only tools listed under `agents.<name>.tools` are exposed to the model. Because many LLM APIs reject `.` in tool names, models see `server__tool` (e.g. `demo__lookup`), while config, events, and hooks use `server.tool` (`demo.lookup`).
- **Sequential execution**: Multiple tool calls requested in one LLM turn execute sequentially, one after another.
- **Parameter binding (`bind`)**: Bound parameters are removed from the model's tool schema and injected by core at execution time (overriding any model attempt to pass them). Three forms are supported:

| Form | Behavior |
|---|---|
| `session_id: core.session_id` | Inject from core or plugin context; call fails if missing |
| `region: { value: "us-west" }` | Inject static value |
| `internal_flag: { omit: true }` | Strip from schema and omit from call |

> Always include sensitive parameters in `bind` even if unused by an agent; unlisted parameters remain visible and writable by the model. Core provides `core.session_id` and `core.run_id`, which no plugin can spoof.

- **Config drift after approval**: Arguments and `bind` values are frozen before gate hooks run. If config changes while suspended would alter the call payload, core aborts the call with `error` so the model must re-request and re-approve.
- **Crash & replay semantics**: Core commits `tool.started` before sending the MCP request. If interrupted before a result arrives:

| `replay` | Recovery Behavior |
|---|---|
| `unsafe` (default) | Does not re-run; records `unknown` and tells the model the action may have already succeeded |
| `safe` | Re-runs with the same `call_id` (only when both pre-crash and post-restart configs mark it `safe`) |

Timeouts and mid-flight transport drops also record `unknown` (only definite pre-connect failures record `error`). Server-declared read-only hints are informational only; core follows `replay` in config.

- **Tool list refresh**: Core re-reads `tools/list` after every reconnect, on `notifications/tools/list_changed`, and every 60 seconds. A stateless server can send no notifications, so after it restarts with new tools or changed schemas, allow up to a minute. A tool that is not listed under `agents.<name>.tools` still needs a config change and a core restart.
- **Correlation metadata**: Core passes `weftline/run_id` and `weftline/call_id` in MCP `_meta`. Replayed calls reuse the exact `call_id` for idempotency.
- **Tool-returned images**: When `models.<name>.vision` is `false` (default), images are replaced with `[image <mime> omitted]`. When `true`, core accepts PNG, JPEG, and WebP (verified against magic bytes, up to 5 MiB per image, subject to the 10-image / 12 MiB per-request cap) and commits them atomically with the tool result. Invalid or oversized images degrade to text markers without failing the run. Events and logs never contain image bytes.

## 8. Concurrency & Limits

Runs in different sessions execute concurrently; runs within the same session execute strictly sequentially.

| Limit | Behavior When Exceeded |
|---|---|
| `limits.llm.concurrency` | Waits; sessions acquire slots fairly and release them during tool execution |
| `limits.llm.reserve` | Dedicated slots per agent carved out of global concurrency (used before shared slots) |
| `limits.tools.<server>.concurrency` | Waits |
| `limits.per_context` | Queues beyond `running`; returns `overloaded` beyond `queued` |
| `limits.queue.max` | Returns `overloaded` without persisting |

Suspended runs release execution slots while holding their session lock. Upon resolution, they re-acquire slots ahead of newly queued runs without being subject to `queue.max`.

## 9. Example Configuration

A complete, runnable configuration lives in [examples/config/weftline.yaml](../examples/config/weftline.yaml). Here is a minimal core excerpt:

```yaml
plugins:
  cli:
    token: ${CLI_PLUGIN_TOKEN}
    allow: [trigger, subscribe]
    agents: [assistant]
  approval:
    token: ${APPROVAL_PLUGIN_TOKEN}
    allow: [subscribe, "hook:tool.before"]
    agents: []

tools:
  demo:
    url: http://127.0.0.1:8000/mcp

agents:
  assistant:
    model: main
    prompt: prompts/assistant.md
    tools:
      demo.lookup: { replay: safe }
      demo.deploy: { replay: unsafe }
    hooks:
      - plugin: approval
        point: tool.before
        mode: gate
        match: [demo.deploy]
        timeout: 5s
        on_failure: block
```

## 10. Compatibility & Errors

- Protocol version is an integer, incremented only on breaking changes.
- Additive fields and event types are non-breaking; both sides must ignore unknown fields and events.
- Exception: unknown hook `action` values returned to core are treated as hook failures (`on_failure`).

### Error Format

Protocol errors use JSON-RPC code `-32000` with a machine-readable `data.code`:

```json
{ "error": { "code": -32000, "message": "session is busy", "data": { "code": "busy" } } }
```

Malformed framing uses standard JSON-RPC codes (`-32700`, `-32600`, `-32601`, `-32602`).

| `data.code` | Meaning |
|---|---|
| `unauthorized`, `forbidden` | Invalid token / missing capability |
| `unsupported_version` | No overlapping protocol version |
| `invalid` | Validation failure or reserved feature used |
| `not_found` | Missing or unauthorized agent, run, session, hook, or subscription |
| `conflict` | Reused `request_id` with different payload, or subscription `filter` mismatch |
| `busy` | Session already has an active run |
| `overloaded` | Queue limit reached; retry later |
| `already_resolved` | Hook already resolved, expired, or run cancelled |
| `internal` | Core internal error; safe to retry |

## 11. Run State Machine & Transactions

![Run State Machine](assets/run-lifecycle.svg)

| State | Holds Session | Uses `per_context` Running Slot |
|---|---|---|
| `queued` | | |
| `running` | ✓ | ✓ |
| `suspended` | ✓ | |
| `resuming` | ✓ | |
| `cancelling` | ✓ | ✓ |
| `completed`, `failed`, `cancelled` | | |

When `max_turns` is reached on a turn that still requests tool calls, those calls are not executed—each receives a `cancelled` result before the run fails with `max_turns`.

### Five Atomic Transactions

Each boundary commits in a single SQLite transaction in strict order:

![Five Atomic SQLite Transactions](assets/transactions.svg)

### Startup Recovery

Before accepting new work, core recovers incomplete runs from SQLite: expired hooks resolve as `block`; `running` runs reclaim their sessions and resume from the last committed transaction; started tools without results follow their `replay` policy; `cancelling` runs finish cancelling; `queued` runs keep their original order.

## 12. Out of Scope for v1

- Real-time audio or video streaming
- Plugin-replaceable agent loops, LLM providers, or storage engines (extended via Rust traits in core)
- Multi-replica core sharing a single database
- Reserved protocol features: `when_busy: "steer"`, `model.before`, user input attachments (`/v1/blobs`)
- Automatic event and image retention pruning (all records are retained in v1)
