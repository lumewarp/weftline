# Weftline Plugin Protocol v1

> Status: Implemented specification for Protocol v1. Reserved features are rejected rather than silently falling back.

Weftline core is the kernel of an agent harness. It keeps only what cannot be moved out without breaking a guarantee: the agent loop, durable state, tool permissions, scheduling, and the event log. Everything else is a plugin. Plugins connect out-of-process over WebSocket/JSON-RPC and MCP.

## 1. Four Integration Points

![Weftline Architecture](assets/architecture.svg)

| Point | Direction | Purpose | Protocol |
|---|---|---|---|
| **Trigger** | plugin → core | Start, steer, inspect, or cancel a run; reset a session | This protocol |
| **Subscribe** | core → plugin | Receive durable events and streaming deltas | This protocol |
| **Hook** | core ⇄ plugin | Inject context, replace earlier conversation, modify arguments, block, or suspend for approval | This protocol |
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

The reply has `{ run_id, status, duplicate }`. When `when_busy` is `steer`, it also has `"steered": true` when the message was added to an active run, or `"steered": false` when a new run was created; `steered` is absent for other `when_busy` values. With `steered: true`, `run_id` is the active run's id and `status` is its current status (`running`, `suspended`, or `resuming`).

| Field | Rules |
|---|---|
| `session` | Automatically prefixed with `<plugin>/` (e.g. `cli/default`). Omit to create a fresh session per run. |
| `request_id` | Required, unique per plugin. Resending returns the original run with `"duplicate": true`. Same ID with different payload returns `conflict`. |
| `input` | Always treated as **untrusted** content. Supports `text` entries and `image` entries (`{ "type": "image", "blob_id": "…" }`; see [User-Uploaded Inputs](#user-uploaded-inputs)). |
| `context` | Automatically namespaced as `<plugin>.<key>` (e.g. `cli.user_id`). Plugins cannot write to other namespaces. Values must be strings, integers, or booleans (no `null`, floats, or nested objects). |
| `metadata` | Attached verbatim to durable events for the originating plugin only. Not present on `message.delta` (correlate via `run_id`). Invisible to the model and other plugins. |
| `when_busy` | `queue` (default): enqueue behind active run. `reject`: return `busy`. `steer`: add the message to the active run, or fall back to `queue` (see [Steering](#steering)). |

Validation order is fixed: **schema & permissions → `request_id` → image blobs and vision → steering → `busy` → queue capacity**. Retrying an already-accepted `request_id` always returns the original run even when the session or queue is busy. Rejected requests do not consume `request_id`. For `when_busy: "steer"`, `request_id` deduplication runs before the steering checks below.

`POST /v1/runs` HTTP status mapping: created `201`, steered or duplicate `200`, `413 invalid` when the body exceeds `server.max_message_bytes`, `invalid` `400`, `unauthorized` `401`, `forbidden` `403`, `not_found` `404`, `conflict`/`busy` `409`, `overloaded` `429`.

`context` is scoped to a **run**, not a session, because different users may participate in the same session.

> **Shared sessions**: Previous messages remain in session history and can influence later runs. `bind` guarantees parameter authenticity, but does not isolate conversational history. Use distinct sessions whenever users must be isolated from one another.

### Steering

`when_busy: "steer"` adds the input to the session's active run instead of creating a new run. The reply's `steered` field says which happened.

A request is steered only when all of these hold:

- The session has an active run in `running`, `suspended`, or `resuming`, and its agent is the request's `agent`. A `cancelling` run is never steered.
- The request's `context` is identical to the active run's `context` (same keys and values). A plugin cannot steer with another caller's identity.
- The agent has no `run.before` gate hook.
- The number of turns already stored for the active run plus `2` does not exceed `max_turns`.

If any condition fails, core creates a new run with the behavior of `when_busy: "queue"` and replies with `"steered": false`. If the conditions hold, the message is added unless the run already has 32 pending steered messages; the 33rd returns `overloaded`. `request_id` deduplication happens before these checks: the same `request_id` returns the original run with `"duplicate": true` and the same `steered` value, even after that run has finished.

A steered message waits until all tool calls requested in the current turn finish, then enters the next model request as a user input. At the start of that turn, before `model.before` hooks run, one SQLite transaction assigns every pending message that turn's number and emits one `run.steered` event per message in arrival order; a committed delivery is never repeated or renumbered after a crash. Messages that arrive after that transaction wait for the next turn; if core has to repeat the turn because it stopped before the reply was stored, the repeated turn also takes the messages that arrived in the meantime. If a run is about to complete because its last turn requested no tools, a pending steered message keeps it alive for another turn. A suspended run can be steered, but steering does not resolve or answer its gate. `run.before` mutate hooks are not asked again for a steered message.

A delivered message belongs to the turn it was delivered for and sits directly before that turn's reply. A `model.before` replacement hides it only if it hides that reply, and a message whose turn has no reply yet is always sent (like the current input) and listed by `hook.read` as an `input` entry.

Pending steered messages do not count against queue limits. Each run has its own limit of 32 pending messages.

If a run is cancelled or fails, steered messages that were never delivered, or were delivered for a turn that never got a reply, remain in session history after that run's turns. A replacement of the last reply of that run does not hide them while that run is the newest one covered by the replacement; they are hidden once a reply of a later run is replaced.

When a steered message is delivered for a turn, core emits `run.steered` (see [Section 5](#5-subscribe)). `POST /v1/runs` returns `200` when steered, `201` when a new run was created, and `200` for a duplicate.

### Session Isolation

Sessions belong to the plugin that created them, with one exception for `model.before` hooks, described below:

- A plugin can only continue, query, or cancel **its own** sessions and runs. Accessing another plugin's session or run returns `not_found` without confirming existence.
- Separate sessions within the same plugin share neither history nor context.
- The model cannot see other sessions; core provides no cross-session search or merge APIs.

The exception is deliberate: configuring another plugin's `model.before` hook grants that plugin read access to the session's conversation through `hook.read` while the hook call is open (see [Section 6](#6-hook)). Configure only trusted plugins.

### Other Trigger Methods

| Method | Behavior |
|---|---|
| `run.cancel { run_id }` | Cancels the run and returns `{ run_id, status }`. Terminal runs are unchanged. |
| `run.get { run_id }` | Returns current run status and final result. |
| `session.reset { session }` | Starts a fresh history boundary for future runs and clears any stored `model.before` replacement; returns `{}`. Returns `not_found` for an unknown session and `busy` if a run is active. |

Always pass the unprefixed `session` name (without `<plugin>/`).

Cancelling a `queued` or `suspended` run takes effect immediately. Cancelling a `running` run transitions it to `cancelling`: core signals the LLM and active tool to stop and waits until the tool exits or `server.cancel_grace` (default `10s`) elapses. No subsequent run in that session starts until cancellation completes.

### Conversation History

Core sends the last `history_runs` runs of the session (default `20`) as whole runs. Every tool call has a matching tool result (including blocked, cancelled, or unknown calls). Oversized tool text is truncated to `max_tool_result_bytes` with a notice. A `model.before` replacement can replace part or all of that history for model calls without changing stored records (see [Section 6](#6-hook)).

When `vision: true` is enabled on the model, images returned by tools in the **current run** are attached in a `user` message following that turn's tool results. Tool images from prior runs are not re-sent—only their text markers remain. User input images from included earlier runs are sent again (see [User-Uploaded Inputs](#user-uploaded-inputs)). A model request never contains more than 10 images or 12 MiB in total; core keeps the newest images and leaves markers for the rest.

If the model reports context-length overflow, core follows the `too_long` path in [Section 6](#6-hook): with `model.before` hooks, it asks them once more for that turn; if nothing was replaced or it is still too long, it halves the history window and retries down to zero history before failing with `context_too_long`. Without `model.before` hooks, it halves the history as before.

### User-Uploaded Inputs

Plugins can upload images and refer to them from `input`. Core never fetches arbitrary URLs supplied by plugins. Tool-returned images over MCP are also supported (see [Section 7](#7-tool)).

`POST /v1/blobs` uploads one image. It uses the same Bearer plugin token as `POST /v1/runs` and requires the `trigger` permission. The request body is the raw image bytes, and `Content-Type` must be `image/png`, `image/jpeg`, or `image/webp` and must match the content. Each image is at most 5 MiB, independent of `server.max_message_bytes`.

Success returns `201` with the blob id, MIME type, and byte size:

```json
{ "blob_id": "blob_01", "mime_type": "image/png", "size": 2048 }
```

Errors are checked in this order: `401` for a missing or invalid token; `403` when the plugin lacks `trigger`; `413 invalid` when the body exceeds 5 MiB; `400 invalid` for a missing or unsupported `Content-Type`, an empty body, or bytes that do not match the declared type; `429 overloaded` when the upload would push the plugin's non-expired unused uploaded blobs above 100 MiB.

Blobs belong to the uploading plugin. Expiry is checked when a blob is used: an unused blob created at least one hour ago is rejected with `not_found`, even before it is physically deleted. Expired unused blobs are deleted at core start and with each accepted upload (no background sweep task), and do not count toward the 100 MiB unused limit. A blob referenced by an accepted run or steered message is marked used in the same transaction that accepts the request; once used, it never expires, is never deleted automatically, and may be reused by the same plugin in later requests. Another plugin's blob is treated as unknown (`not_found`).

An input part may be `{ "type": "image", "blob_id": "blob_01" }`. An input needs at least one non-blank text part or at least one image part; text is not required when an image is present.

Image input is validated in this order:

- More than 10 image parts in one input request returns `invalid` (before `request_id` deduplication).
- After `request_id` deduplication, an unknown, foreign, or expired `blob_id` returns `not_found` (without consuming `request_id`).
- If the agent's model has `vision: false`, the input returns `invalid`. If `vision` is turned off after the image was accepted, stored user images from the current input and history are sent as `[image <mime> omitted]` text markers instead of failing, and retrying an already-accepted `request_id` still returns the accepted run.

Accepted runs keep their blobs, including images from earlier runs in `history_runs`.

User input images are sent again in later runs, preserving the exact order of text and image parts within each input. Tool images stay current-run only. One unified budget of 10 images and 12 MiB is shared across all visible user images and current-run tool images of a model request, keeping the newest images by position in the conversation; core selects which images fit from their sizes first without loading bytes of images that will not be sent. Dropped user images leave `[image <mime> omitted]` markers in place. Tool images rejected when the result is stored carry `[image <mime> omitted: …]` markers. If the per-request budget drops older current-run tool images, their tool result keeps its `[image <mime>]` markers, and a note counts the omitted older tool images when tool images are still attached. Images hidden by `history_runs`, history halving, or a `model.before` replacement are not loaded and do not consume budget. Hooks that receive `input` see an image part only as `{ "type": "image", "blob_id": … }`, and `hook.read` renders them as `[image]`. Hooks, events, and logs never contain image bytes; they may contain only `blob_id`, MIME type, size, and text markers.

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

`run_id` is `null` for events not tied to a run, such as `session.reset`. `metadata` is present only for the plugin that started the run.

`filter` supports `origin` (`self` or `any`), `agents`, and `types`. `types` accepts exact event names and prefix patterns including `run.*`, `message.*`, `model.*`, `session.*`, and `tool.*`. By default, plugins only receive events for their own runs. Observing runs triggered by other plugins requires listing those agents in `plugins.<name>.observe`—this grants **read-only event access** and does not allow continuing the session.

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
| `model.completed` | One for each stored model reply, in the same transaction and before `message.completed` when there is text |
| `session.reset` | Session history reset succeeded |
| `run.steered` | A steered message was delivered to a turn for the first time |
| `tool.started` | Committed to SQLite immediately before calling MCP |
| `tool.completed` | `outcome` is `ok`, `error`, `blocked`, `cancelled`, or `unknown` |

Every `tool.started` is paired with a `tool.completed` prior to the terminal run event. If a run is cancelled or fails while a started tool has no result, its `tool.completed` has outcome `unknown`; calls that never started get a `cancelled` result without a `tool.started` event.

### Event `data` Payloads

| Type | Fields |
|---|---|
| `run.suspended` | `hook_id`, `expires_at` |
| `run.completed` | `text` (final assistant message, may be `null`) |
| `run.failed` | `code`, `message` |
| `message.*` | `message_id`, `turn`, `text` (`delta` contains incremental text only) |
| `model.completed` | `message_id`, `turn`, `usage` (`prompt_tokens`, `completion_tokens`, `cached_tokens`, `reasoning_tokens`; unknown values are `null`; `null` when the endpoint reported none) |
| `session.reset` | `{}`; `run_id` is `null`, no `metadata` |
| `run.steered` | `request_id`, `turn` (observers see only `turn`) |
| `tool.started` | `call_id`, `turn`, `tool`, `arguments` |
| `tool.completed` | `call_id`, `turn`, `tool`, `outcome`, `text` (tool text with image markers, never image bytes) |

`model.completed` commits in the same transaction as the reply, before `message.completed`, and is emitted for every stored model reply, including replies that contain only tool calls. Failed and retried calls are not counted. Observers receive it too.

`session.reset` is emitted only after a successful reset. Its `agent` is that of the session's newest run, so plugins that `observe` that agent receive it. `metadata` is never present and `run_id` is `null`.

`run.steered` is emitted once for each steered message when it is delivered to a turn; `turn` is that turn's number. Its `metadata` is the metadata of the steering request. Observers from other plugins see only `{ "turn": … }`, without `request_id`, and never see metadata.

`run.failed` `code` values: `blocked_by_hook`, `max_turns`, `context_too_long`, `llm_error`, `internal`. No events are emitted for a run after its terminal event.

## 6. Hook

Hooks pause execution to inspect, modify, or gate critical transitions:

| Hook Point | Typical Use |
|---|---|
| `run.before` | Inject instructions/background, enforce quotas |
| `model.before` | Replace earlier conversation before each model call |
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

`bound` contains core-injected parameters (read-only to the hook). `context` contains only namespaces authorized for this plugin. For `run.before`, `data` contains `{ "input": […] }` (and any prior injected text for gate hooks). The `model.before` payload is described below.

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
- Injected content is persisted with the run in SQLite so restarts reuse the exact same snapshot.
- Exceeding `max_added_bytes` (default 32 KiB) fails the hook.

### `model.before`

`model.before` runs before each model call; on a context-overflow retry it runs once more with `reason: "too_long"` (see below). It supports `mutate` only: `mode: gate` is rejected by config validation as reserved, and `match` is not allowed. The plugin registers `model.before` in `initialize` and needs `hook:model.before` in `plugins.<name>.allow`. Several hooks run in config order and each sees the conversation left by the one before. No LLM concurrency slot is held while waiting for the hook.

```json
{
  "method": "hook.call",
  "params": {
    "hook_id": "hook_77",
    "point": "model.before",
    "mode": "mutate",
    "agent": "assistant",
    "run_id": "run_02",
    "session": "cli/default",
    "context": {},
    "timeout_ms": 5000,
    "data": {
      "turn": 7,
      "reason": "turn",
      "usage": {
        "prompt_tokens": 81234,
        "completion_tokens": 512,
        "cached_tokens": null,
        "reasoning_tokens": null
      },
      "conversation": [
        { "message_id": "msg_a", "run_id": "run_01", "bytes": 5120 },
        { "message_id": "msg_b", "run_id": "run_02", "bytes": 70211 }
      ]
    }
  }
}
```

`data` fields:

- `turn`: the 1-based number of the turn about to run.
- `reason`: `turn`, or `too_long` for the retry described below.
- `usage`: usage of the newest model reply in this run, or on turn 1 of the session's newest reply from an earlier run; `null` if unknown. The shape is the same as `model.completed` usage, with unknown fields `null`.
- `conversation`: the model replies the request would contain, oldest first, each `{ message_id, run_id, bytes }`. Replies hidden by `history_runs` or an earlier replacement are not listed. `bytes` is the UTF-8 size of that turn's text: the text parts of the input sent just before the reply (the run input text at turn 1, or steered message texts before a later turn), the reply text, its tool arguments, and its tool results. No content is sent, and images and `run.before` background injections do not count toward `bytes`.

A hook replies `{ "action": "continue" }` or:

```json
{
  "action": "modify",
  "data": {
    "replace_through": "msg_a",
    "text": "Summary of the earlier conversation: …"
  }
}
```

- `replace_through` must be a `message_id` in `conversation` and `text` must be a string; anything else is a hook failure.
- `text` may be empty, which drops the replaced part. Its UTF-8 size counts against `max_added_bytes`; exceeding it is a hook failure.
- `block` and `suspend` are invalid replies for this `mutate` hook and count as hook failures.
- Everything up to and including the chosen reply is replaced for the model: user inputs and steered messages, replies, tool calls and results, images, and any earlier replacement. A turn is never split, so tool calls keep their results. The current run's own input is never hidden by a replacement (image limits still apply).
- The model sees: system prompt and `run.before` instructions; replacement text as a user message (omitted when `text` is empty); kept earlier turns; current input; kept turns of this run.

The replacement is stored with the session in the same SQLite transaction that marks the hook as answered. It applies to later turns and later runs until it is replaced again or the session is reset. Existing events, turns, and tool results are not changed or deleted. Each hook's accepted replacement commits with its answer, so a later hook's failure does not undo an earlier one.

`on_failure` is `continue` by default, which skips the failed hook and leaves the conversation unchanged by it; `block` fails the run with `blocked_by_hook`. An offline hook plugin makes every turn wait for its `timeout`, so make it no longer than the plugin needs: short if it answers from work it did earlier, longer if it summarizes while core waits.

`history_runs` still limits which earlier runs are considered at all. Use a high `history_runs` value for agents with this hook so the hook can see and replace older history.

**Too long:** if the endpoint reports context overflow on a turn, core asks the `model.before` hooks again once for that turn with `reason: "too_long"` and the conversation after any earlier replacement. If the `too_long` pass makes no replacement, or the retry is still too long, core halves the history window on each overflow as before and finally fails with `context_too_long`; the stored replacement stays in the request. Transport retries within one call do not ask the hooks again.

**Crash:** the replacement and the answered mark commit atomically. If core crashes before that commit, it asks the hook again with the same `hook_id` after restart. After the commit it does not ask that hook again for that turn and reason; it reuses the stored answer and replacement. The normal and `too_long` calls for one turn use different `hook_id`s.

#### `hook.read`

Only the plugin that owns the open `model.before` hook can read its conversation:

```json
{ "method": "hook.read", "params": { "hook_id": "hook_77" } }
```

```json
{
  "result": {
    "entries": [
      { "type": "replacement", "text": "Summary of the earlier conversation: …" },
      { "type": "input", "run_id": "run_01", "input": "Check the status of billing" },
      {
        "type": "reply",
        "run_id": "run_01",
        "message_id": "msg_a",
        "text": "",
        "tool_calls": [
          { "call_id": "call_01", "tool": "demo.lookup", "arguments": "{\"service\":\"billing\"}" }
        ]
      },
      {
        "type": "tool_result",
        "run_id": "run_01",
        "message_id": "msg_a",
        "call_id": "call_01",
        "outcome": "ok",
        "text": "Billing is degraded."
      }
    ],
    "next": null
  }
}
```

- Request: `{ hook_id, after }`. `after` is the opaque string from the previous page's `next`; omit it for the first page. Result: `{ entries, next }`; `next` is `null` on the last page.
- Access: allowed only for the plugin that owns the hook, while the hook is unanswered and has not timed out; otherwise `not_found`. Malformed params use `-32602`; an invalid `after` token for an open hook returns `invalid`. Reading another plugin's session through this hook is intended: configuring the `model.before` hook grants it. This is a trust decision, and core does not apply session isolation to `hook.read`.
- Entries are in conversation order with shapes `{ type: "replacement", text }`, `{ type: "input", run_id, input }`, `{ type: "reply", run_id, message_id, text, tool_calls }`, and `{ type: "tool_result", run_id, message_id, call_id, outcome, text }`. A replacement entry comes first when replacement text is non-empty. Each `input` joins its parts in order with `\n`: text parts as written and images as `[image]` markers. `reply.text` is a string, empty when the reply had no text. `tool_calls` lists the calls the model wrote, in order, each `{ call_id, tool, arguments }`: `tool` is the configured `server.tool` name (or the wire name if unknown), and `arguments` is the text exactly as the model wrote it, so it never contains values that core bound or a hook changed. A `reply` entry is followed by one `tool_result` entry per tool call in order; its `message_id` is the reply's `message_id` and `outcome` is one of `ok`, `error`, `blocked`, `cancelled`, or `unknown`. Images appear only as text markers, never bytes; reasoning is not included; the system prompt and `run.before` injections are not included.
- The current run's input is included as an `input` entry at its position in the conversation. Steered messages are also `input` entries at their positions. Replies and parts hidden by `history_runs` or by an existing replacement are not included.
- A page's serialized JSON stays below `server.max_message_bytes`. Entries are packed whole. If one text field (replacement text, input, reply text, a tool name or argument, or tool result text) is too large to fit in a page, core cuts it to fit and sets `"truncated": true` on that entry. If an entry still does not fit as the only entry, core also cuts its remaining text fields, then drops tool calls from the end, until the page fits, marking the entry `"truncated": true`. The cut text is not returned by later pages; `next` continues with the following entry. The fixed fields of an entry need a few hundred bytes, so a limit below 1 KiB may be exceeded.

`hook.read` on a hook that does not exist returns `not_found`.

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
- A hook past `expires_at` resolves as `block` (including expirations that occurred while core was down). `expires_at` cannot exceed `server.max_suspend` (default `24h`); a later value makes the `suspend` reply a hook failure.
- `hook.resolve` may arrive before the `suspend` response is processed and is still honored.
- Only `gate` hooks can be resolved this way; a `mutate` hook returns `not_found` and is answered by its reply alone.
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
- **Tool-returned images**: When `models.<name>.vision` is `false` (default), images are replaced with `[image <mime> omitted]`. When `true`, core accepts PNG, JPEG, and WebP (verified against magic bytes, up to 5 MiB per image, subject to the 10-image / 12 MiB per-model-request cap shared with user input images) and commits them atomically with the tool result. Invalid or oversized images degrade to text markers without failing the run. Tool images are sent only in the current run. Hooks, events, and logs never contain image bytes.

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

Pending steered messages do not count against queue limits; each run allows at most 32 pending messages.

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
- `run_id` is `null` for events not tied to a run (`session.reset`); subscribers without a `types` filter receive new event types too and must accept a null `run_id`.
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
| `invalid` | Validation failure or unsupported feature used |
| `not_found` | Missing or unauthorized agent, run, session, hook, subscription, or blob |
| `conflict` | Reused `request_id` with different payload, or subscription `filter` mismatch |
| `busy` | Session already has an active run |
| `overloaded` | Queue, steering, or upload limit reached; retry later |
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

### Run Loop Transactions

Each boundary commits in a single SQLite transaction in strict order; optional steps run only when a steered message is waiting or the agent has the matching hook:

![Run Loop SQLite Transactions](assets/transactions.svg)

### Startup Recovery

Before accepting new work, core recovers incomplete runs from SQLite: expired hooks resolve as `block`; `running` runs reclaim their sessions and resume from the last committed transaction; started tools without results follow their `replay` policy; `cancelling` runs finish cancelling; `queued` runs keep their original order.

## 12. Out of Scope for v1

- Real-time audio or video streaming
- Plugin-replaceable agent loops, LLM providers, or storage engines (extended via Rust traits in core)
- Multi-replica core sharing a single database
- `model.before` gates (`mode: gate`, reserved) and spending caps
- Automatic event retention pruning (all records are retained in v1); used uploaded blobs are retained indefinitely, and uploaded blobs not used by a run expire after one hour (see [User-Uploaded Inputs](#user-uploaded-inputs))
