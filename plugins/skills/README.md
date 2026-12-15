# Skills Plugin

`plugins/skills` is an MCP server that serves a read-only directory of skills through one tool, `skills.view`. Skill names and descriptions are embedded in the tool description; the model reads the full `SKILL.md` and companion scripts only when it needs them. The plugin never writes to disk and the model cannot modify the files.

![Skills and Context Data Flow](../../docs/assets/skills-context.svg)

## Starting

```bash
uv run plugins/skills/skills.py
```

```text
skills: http://127.0.0.1:8002/mcp (1 skills)
```

The plugin is optional. Without it, core omits `skills.view`.

## Skill Folders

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

## Limits and Environment Variables

- **Skill file cap**: 60 KiB per file (oversized or non-UTF-8 files return an error rather than partial output).
- **Skill catalog budget**: The `skills.view` tool description targets ≤ 16,000 characters, proportionally shortening descriptions while keeping all skill names.

| Variable | Default | Description |
|---|---|---|
| `SKILLS_DIR` | `examples/config/skills` | Skill root directory |
| `SKILLS_PORT` | `8002` | Listening port (bound to `127.0.0.1`) |

## Manual Verification

With `core`, `skills`, and the CLI running:

1. **Discovery**: Ask `What skills are available?` and expect `cpu-report`.
2. **Test live hot-reload**: While `core` and `skills.py` are running, add a temporary skill:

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

## Tests

```bash
uv run plugins/tests/test_skills.py
```
