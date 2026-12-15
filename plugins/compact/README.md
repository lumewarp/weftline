# Compact Plugin

`plugins/compact` is a `model.before` mutate hook that keeps long conversations short. When a conversation grows past a token threshold — or when the model reports context overflow (`too_long`) — it reads the older turns with `hook.read`, asks a configured **summarizer agent** in core to write a summary, and replaces the older turns with that summary while keeping the newest turns word for word.

The plugin holds no LLM API key of its own. It uses only the core plugin protocol (`trigger` and `hook:model.before`) to run the summarizer agent.

## Starting

With `.env` loaded:

```bash
uv run plugins/compact/compact.py
```

Or via `make`:

```bash
make compact
```

The plugin is optional. With the default `on_failure: continue`, if it is offline core waits for the hook `timeout` and then proceeds with the unmodified conversation.

## Configuration

Add a cheap, tool-free `summarizer` agent, register the `compact` plugin, and attach the `model.before` hook to the agents you want compacted. Set a high `history_runs` on compacted agents so core does not drop older turns before `compact` can summarize them, and give the hook enough `timeout` (for example `120s`) for the summarizer to finish.

```yaml
models:
  main:
    base_url: ${LLM_BASE_URL}
    api_key: ${LLM_API_KEY}
    model: ${LLM_MODEL}
  cheap:
    base_url: ${LLM_BASE_URL}
    api_key: ${LLM_API_KEY}
    model: ${SUMMARIZER_MODEL}

plugins:
  compact:
    token: ${COMPACT_PLUGIN_TOKEN}
    allow: [trigger, "hook:model.before"]
    agents: [summarizer]

agents:
  summarizer:
    model: cheap
    prompt: prompts/summarizer.md
    history_runs: 0
    max_turns: 1

  assistant:
    model: main
    prompt: prompts/assistant.md
    history_runs: 200
    hooks:
      - plugin: compact
        point: model.before
        mode: mutate
        timeout: 120s
        on_failure: continue
        max_added_bytes: 32768

limits:
  llm:
    concurrency: 8
    reserve:
      summarizer: 1
  queue:
    max: 200
```

### Concurrency and `limits`

Multiple sessions can compact at the same time; each compaction step runs in its own fresh session (`compact-<hook_id>-s<step>`), so sessions never block each other or mix summaries.

A run waiting on `model.before` does **not** hold an LLM concurrency slot (`crates/weftline/src/engine` runs `model.before` before acquiring `llm_slot`, and drops the slot before retrying on `too_long`), and does **not** count against `limits.queue.max`. It does hold its own `limits.per_context` running slot, which does not affect `compact` because `compact` starts summarizer runs with an empty `context`.

However, if other active sessions are occupying all `limits.llm.concurrency` slots at the same time, the summarizer run will wait in the shared LLM queue and may hit the hook deadline. Reserve at least one LLM slot for `summarizer` (or more if many sessions compact concurrently) while keeping `limits.llm.concurrency` strictly greater than the sum of reserves:

```yaml
limits:
  llm:
    concurrency: 8
    reserve:
      summarizer: 2
```

Also keep `limits.queue.max` high enough that summarizer runs are not rejected with `overloaded` during traffic spikes.

## How It Works

1. **Fast path**: if `reason` is `"turn"` and `usage.prompt_tokens` is at or below `COMPACT_TRIGGER_TOKENS` (or, when `usage` is missing, `sum(bytes) // 3` is at or below the limit), the plugin replies `continue` immediately without calling `hook.read`.
2. **Keeping recent turns**: it keeps the newest turns verbatim up to `COMPACT_KEEP_BYTES` (always at least the newest turn). On `reason: "too_long"`, it always compacts, uses the smaller `COMPACT_TOO_LONG_KEEP_BYTES` budget, and also replaces the newest turn when that alone exceeds the budget. If nothing can be replaced, it replies `continue`.
3. **Reading and summarizing**: it pages through `hook.read`, takes everything up to and including the chosen `replace_through` turn (including any earlier replacement so facts survive repeated compaction, and excluding kept turns), shortens very long tool arguments/results in the middle, and wraps the text in `<conversation_data>` tags marked strictly as data, not instructions.
4. **Large conversations**: if the prompt would exceed `COMPACT_MAX_REQUEST_BYTES`, it summarizes in deterministic steps, passing `<summary_so_far>` into each subsequent step.
5. **Restart safety**: `request_id` and `session` are derived deterministically from `hook_id` and step index. If core or the plugin restarts mid-hook and core re-sends `hook.call` with the same `hook_id`, `run.start` deduplicates against the existing summarizer run instead of paying twice.
6. **Failure handling**: if the summarizer fails, returns empty text, is rejected as busy/overloaded, or exceeds the plugin's own deadline (shorter than the hook's `timeout_ms`), the plugin cancels the summarizer run and replies `continue`. It never invents a summary and never drops conversation without one.
7. **Size limit**: the final summary is cut to `COMPACT_MAX_SUMMARY_BYTES` on a UTF-8 boundary so it stays below core's `max_added_bytes`.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `COMPACT_PLUGIN_TOKEN` | required | Must match `plugins.compact.token` in `weftline.yaml` |
| `WEFTLINE_URL` | `ws://127.0.0.1:8787/plugin/v1` | Core WebSocket endpoint |
| `COMPACT_SUMMARIZER_AGENT` | `summarizer` | Agent name used to generate summaries (the plugin never compacts this agent) |
| `COMPACT_TRIGGER_TOKENS` | `100000` | Compact when `usage.prompt_tokens` (or `sum(bytes) // 3` if unknown) exceeds this value |
| `COMPACT_KEEP_BYTES` | `24000` | Byte budget of newest turns kept verbatim on normal turns |
| `COMPACT_TOO_LONG_KEEP_BYTES` | `COMPACT_KEEP_BYTES // 4` | Smaller byte budget kept verbatim on `reason: "too_long"` |
| `COMPACT_MAX_REQUEST_BYTES` | `120000` | Max UTF-8 bytes per summarizer request (capped at 900,000 below `max_message_bytes`) |
| `COMPACT_MAX_SUMMARY_BYTES` | `28000` | Max UTF-8 bytes returned as replacement text (keep below hook `max_added_bytes`) |
| `COMPACT_MAX_TOOL_RESULT_BYTES` | `8000` | Max UTF-8 bytes per tool argument or result before middle-truncation |
| `COMPACT_DEADLINE_MARGIN_SEC` | `5.0` | Seconds before hook `timeout_ms` at which the plugin cancels the summarizer and replies `continue` |
| `COMPACT_DEADLINE_SEC` | unset | Optional hard cap in seconds on the plugin's own deadline per hook |

## What It Does Not Do

- It does not modify or delete stored events in SQLite; replacements only affect what core sends to the model.
- It does not summarize images (only the text markers returned by `hook.read`).
- It does not run in the background between turns; it runs synchronously while core waits on `model.before`.
- It does not log conversation text or summaries — only ids, sizes, counts, and timings.

## Trust Note

Configuring `compact` as a `model.before` hook on an agent grants it read access (via `hook.read`) to that agent's conversation across all sessions while each hook call is open, bypassing normal plugin session isolation. Configure `compact` only for agents whose conversations you trust it and the `summarizer` model endpoint to read.

The conversation text becomes the input of a summarizer run: core stores it with that run, and any plugin with a hook on the `summarizer` agent or `observe` access to it can read the input or the summary. Use a dedicated `summarizer` agent without tools, extra hooks, or observers. Text in a conversation can try to steer the summarizer; without tools, it can only affect the summary.

## Tests

```bash
uv run plugins/tests/test_compact.py
```

Uses `WEFTLINE_BIN` if set, otherwise `target/debug/weftline`. Skips cleanly if the binary is missing.
