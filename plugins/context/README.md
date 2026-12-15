# Context Plugin

`plugins/context` is a `run.before` mutate hook. Before each run it reads `SOUL.md` (persona and guidelines) and the user's own `USER.md` (background) from disk and injects them into the request. It never writes to disk and the model cannot modify the files.

![Skills and Context Data Flow](../../docs/assets/skills-context.svg)

## Starting

With `.env` loaded:

```bash
uv run plugins/context/context.py
```

```text
context: reading SOUL.md and USER.md from .../examples/config/context
```

The plugin is optional. Without it, runs wait up to the 5-second hook timeout before proceeding normally.

## `SOUL.md` and `USER.md`

Default directory: `examples/config/context`:

```text
examples/config/context/
  SOUL.md                          # Shared across all agents
  agents/<agent>/SOUL.md           # Overrides shared SOUL.md for <agent>
  users/<plugin>/<user_id>/USER.md # Scoped by plugin and user ID
```

`examples/config/context/users/` is listed in `.gitignore` to keep personal context out of version control.

- **`SOUL.md`** is injected into `instructions` (appended after the agent's system prompt) to define tone and guidelines.
- **`USER.md`** is injected into `background` (marked as reference context, not system directives).
- Files are read fresh before every run—edits take effect on the next run without restarting.

### User Identity Resolution

1. `plugins/cli` attaches `context: { "user_id": "<user>" }` on `run.start` (defaulting to the OS login name, or set via `--user <name>`). Core namespaces it to `cli.user_id`.
2. `weftline.yaml` authorizes `plugins.context` to read `cli.user_id` via `plugins.context.context: [cli.user_id]`.
3. `CONTEXT_USER_KEYS` (default `cli.user_id`) maps the key to `users/<plugin>/<user_id>/USER.md`.

To support additional trigger plugins, add their `<plugin>.<key>` entries to both `plugins.context.context` in `weftline.yaml` and `CONTEXT_USER_KEYS` (comma-separated, at most one key per plugin so user directories never collide).

Symlinks and hard links under `users/` are rejected.

### Enforcing Required Context

By default, `run.before` `mutate` hooks fall back to `continue` on timeout or disconnect. To require `SOUL.md` loading (blocking runs if `context` is offline), set `on_failure: block`:

```yaml
hooks:
  - plugin: context
    point: run.before
    mode: mutate
    timeout: 5s
    on_failure: block
```

## Limits and Environment Variables

- **SOUL / USER caps**: 12 KiB per file (truncated with a notice and log entry); 30 KiB combined per hook reply (below core's 32 KiB `max_added_bytes`).

| Variable | Default | Description |
|---|---|---|
| `CONTEXT_PLUGIN_TOKEN` | required | Must match `plugins.context.token` in `weftline.yaml` |
| `CONTEXT_DIR` | `examples/config/context` | Root directory for `SOUL.md` and `users/` |
| `CONTEXT_USER_KEYS` | `cli.user_id` | Comma-separated `<plugin>.<key>` list (max 1 per plugin) |
| `WEFTLINE_URL` | `ws://127.0.0.1:8787/plugin/v1` | Core WebSocket endpoint |

## Manual Verification

Start `core`, `context`, and the CLI as `alice`:

```bash
uv run plugins/cli/cli_chat.py --agent assistant --session default --user alice
```

1. **Test `SOUL.md`**: Send an open-ended greeting (`Say hello briefly`). Expect a concise response matching `examples/config/context/SOUL.md`.
2. **Test `USER.md`**: In another terminal, create `alice`'s profile:

   ```bash
   mkdir -p examples/config/context/users/cli/alice
   cat > examples/config/context/users/cli/alice/USER.md <<'EOF'
   User is Alice. Prefers bullet-point answers and works primarily in Python.
   EOF
   ```

   Ask `What do you know about my preferences?` and verify the model reflects `USER.md`.

## Tests

```bash
uv run plugins/tests/test_context.py
```
