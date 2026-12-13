# Skills and Context Plugins

Two bundled plugins separate on-demand operational guides from per-run persona and user background:

- **`plugins/skills`** (MCP tool server): Serves a read-only directory of skills via `skills.view`. Skill names and descriptions are embedded in the tool description; the model reads full `SKILL.md` instructions and companion scripts only when needed.
- **`plugins/context`** (`run.before` mutate hook): Reads `SOUL.md` (persona and guidelines) and per-user `USER.md` (background) from disk before each run and injects them into the request.

Neither plugin writes to disk or allows the model to modify files.

![Skills and Context Data Flow](../assets/skills-context.svg)

## Starting the Plugins

Load `.env` in each terminal before starting:

```bash
uv run plugins/skills/skills.py
```

```bash
uv run plugins/context/context.py
```

Expected output:

```text
skills: http://127.0.0.1:8002/mcp (1 skills)
context: reading SOUL.md and USER.md from .../examples/config/context
```

Both are optional. Without `skills`, core omits `skills.view`. Without `context`, runs wait up to the 5-second hook timeout before proceeding normally.

## Skills

Default directory: `examples/config/skills` (using the `agentskills.io` layout):

```text
examples/config/skills/
  cpu-report/
    SKILL.md
    scripts/
      plot_cpu.py
```

Minimal `SKILL.md`:

```markdown
---
name: cpu-report
description: Turn a CPU utilization CSV file into a time-series chart (PNG) and a short summary using workspace tools.
---

# CPU Report

1. Import the CSV into `/work` with `workspace__import`.
2. Inspect the columns, run the script, and export the PNG with `workspace__export`.
```

### Rules & Behavior

- Only top-level subdirectories under `SKILLS_DIR` are scanned; dotfiles and regular files are ignored.
- `name` must match `[a-z0-9-]` (1–64 chars, no leading/trailing `-` or `--`) and match its directory name; `description` must be non-empty (max 1024 chars). Extra YAML keys are ignored.
- Invalid skills (missing `SKILL.md`, bad YAML, > 60 KiB, non-UTF-8, or symlinks escaping the directory) are skipped individually with a one-time warning on `stderr`.
- **Live hot-reload**: `skills.py` polls every 2 seconds and emits MCP `notifications/tools/list_changed` when skills are added, modified, or removed—core refreshes the catalog automatically **without restarting**. `skills.view` reads files fresh from disk on every call. Dotfiles (e.g. `.git`, `.env`) are never listed or readable.
- `skills.view` returns text only; companion scripts are not automatically copied into a workspace sandbox, so keep scripts concise.
- **Per-agent catalogs**: To expose different skill sets to different agents, run separate `skills.py` instances with distinct `SKILLS_DIR` and `SKILLS_PORT`, register each under `tools` in `weftline.yaml`, and allow-list only the desired server per agent.
- **Trust boundary**: The model treats skill contents as trusted instructions—only include reviewed skills.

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

- **Skill file cap**: 60 KiB per file (oversized or non-UTF-8 files return an error rather than partial output).
- **Skill catalog budget**: The `skills.view` tool description targets ≤ 16,000 characters, proportionally shortening descriptions while keeping all skill names.
- **SOUL / USER caps**: 12 KiB per file (truncated with a notice and log entry); 30 KiB combined per hook reply (below core's 32 KiB `max_added_bytes`).

| Variable | Plugin | Default | Description |
|---|---|---|---|
| `SKILLS_DIR` | `skills.py` | `examples/config/skills` | Skill root directory |
| `SKILLS_PORT` | `skills.py` | `8002` | Listening port (bound to `127.0.0.1`) |
| `CONTEXT_PLUGIN_TOKEN` | `context.py` | required | Must match `plugins.context.token` in `weftline.yaml` |
| `CONTEXT_DIR` | `context.py` | `examples/config/context` | Root directory for `SOUL.md` and `users/` |
| `CONTEXT_USER_KEYS` | `context.py` | `cli.user_id` | Comma-separated `<plugin>.<key>` list (max 1 per plugin) |
| `WEFTLINE_URL` | `context.py` | `ws://127.0.0.1:8787/plugin/v1` | Core WebSocket endpoint |

## Manual Verification

Start `demo_tools`, `core`, `approval`, `skills`, `context`, and `cli` (passing `--user alice`):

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
3. **Test skill discovery**: Ask `What skills are available?` and expect `cpu-report`.
4. **Test live hot-reload**: While `core` and `skills.py` are running, add a temporary skill:

   ```bash
   mkdir -p examples/config/skills/hello-demo
   cat > examples/config/skills/hello-demo/SKILL.md <<'EOF'
   ---
   name: hello-demo
   description: Reply with a short greeting and mention the word weftline-skill-ok.
   ---

   When asked to test the hello-demo skill, include the exact token `weftline-skill-ok`.
   EOF
   ```

   Wait ~2 seconds, then ask `List skills, read hello-demo, and follow it`. Expect `skills__view` to be called and `weftline-skill-ok` in the response without restarting anything. Delete `examples/config/skills/hello-demo` afterward.
