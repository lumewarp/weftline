# Shared Workspace Code

Not a plugin. [`workspace`](../workspace/README.md) and [`workspace-slim`](../workspace-slim/README.md) are two sandboxes with the same tools, and this folder holds the code they share. This page describes what is the same in both.

| File | Responsibility |
|---|---|
| `files.py` | Staging store (`$MSB_HOME/files` or `/data/files`): quota reservation, atomic writes, filename sanitization, TTL expiry |
| `web.py` | Bearer token auth, `/files` routes, response size caps |

## Choosing a Sandbox

| | `workspace` | `workspace-slim` |
|---|---|---|
| **Host requirement** | `/dev/kvm` | Linux Landlock (kernel 5.13+) |
| **Isolation model** | One KVM microVM per session | One fresh process per call: Deno permissions + Landlock + seccomp |
| **Isolation strength** | Stronger (hardware virtualization) | Lighter (shares host kernel) |
| **Runtime environment** | Full Linux: shell, Python 3.12, git, ripgrep | Python 3.14 only (Pyodide / WASM) |
| **Background processes** | Supported until VM stops | Not supported |
| **Default port** | `8001` | `8003` |
| **Example agent** | `assistant` | `assistant-slim` |

Use `workspace` whenever `/dev/kvm` is available; use `workspace-slim` on hosts without KVM. Both ship with `pandas`, `scipy`, `matplotlib`, and `tabulate`, run completely offline, and disallow runtime package installation.

Assign **only one** workspace type per agent—each maintains its own `/work` directory, and the model cannot tell which files live in which server.

## MCP Tools

| Tool | Purpose |
|---|---|
| `run` | Execute shell commands (`workspace`) or Python code (`workspace-slim`) |
| `view` | Inspect an image in `/work` (requires `vision: true` on the model) |
| `import` | Copy an uploaded file from staging into `/work` (requires `WORKSPACE_FILES_TOKEN`) |
| `export` | Copy a file from `/work` into staging for user download (requires `WORKSPACE_FILES_TOKEN`) |

The example config wires all four tools to each agent and binds `session_id: core.session_id` so the model cannot access another session's `/work`.

To enable `view`, uncomment `vision: true` under `models.main` in [examples/config/weftline.yaml](../../examples/config/weftline.yaml) (for models that support OpenAI-format `image_url` inputs).

## File Transfer & Execution Flow

![Workspace File and Execution Flow](../../docs/assets/workspace-flow.svg)

## Design Principles

- **Clean separation**: Agent loop, LLM credentials, permissions, approvals, and event logging stay in Weftline core. Sandboxes are standalone MCP servers that only execute code and serve `/files`.
- **Zero trust for executed code**: Model-generated code is always treated as untrusted. It has no network access, no visibility into server environment variables or files, and no access to other sessions.
- **Per-session `/work`**: `workspace` assigns one microVM per session; `workspace-slim` spawns a fresh jailed process per call mounted to that session's `/work`.

![Sandbox Isolation Architecture](../../docs/assets/sandbox-layers.svg)

## Authentication Tokens

Both servers read the same environment variables from `.env`:

| Variable | Purpose | When Unset |
|---|---|---|
| `WORKSPACE_TOKEN` | Authenticates MCP calls between core and the workspace server | Any client reaching the port can invoke tools |
| `WORKSPACE_FILES_TOKEN` | Authenticates `/files` and enables `import`, `export`, and CLI `/upload` & `/download` | Only `run` and `view` are available |

Both tokens must be distinct (the server refuses to start if they match) and cannot substitute for each other. If they are not yet in `.env`:

```bash
echo "WORKSPACE_TOKEN=$(openssl rand -hex 24)" >> .env
echo "WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

Restart both the workspace container and core after changing tokens.

The workspace server trusts `session_id` from authenticated MCP requests, so examples bind strictly to `127.0.0.1`. Place behind a TLS reverse proxy for cross-host traffic.

## File Transfer

### Via CLI

```bash
# Default (workspace on port 8001)
uv run plugins/cli/cli_chat.py --agent assistant

# For workspace-slim on port 8003
WORKSPACE_URL=http://127.0.0.1:8003 uv run plugins/cli/cli_chat.py --agent assistant-slim
```

- `/upload <file>`: Uploads to staging and attaches `Attached file: file_… (name, size)` to the next prompt so the model can call `import`.
- `/download <ID> [dest]`: Downloads an exported file (defaults to current directory; refuses to overwrite existing files).

### Via HTTP

Replace `8001` with `8003` for `workspace-slim`:

```bash
# Upload — returns { "id", "name", "size", "expires_at" }
curl --fail-with-body "http://127.0.0.1:8001/files?name=cpu.csv" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN" \
  --data-binary @cpu.csv

# Download
curl --fail -o cpu.csv "http://127.0.0.1:8001/files/<FILE_ID>" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN"
```

## Shared Limits

| Limit | Default | Environment Variable(s) | On Exceed |
|---|---|---|---|
| Execution timeout | 60 s (max 300 s requested by model) | `WORKSPACE_DEFAULT_TIMEOUT_SECONDS`, `WORKSPACE_MAX_TIMEOUT_SECONDS` | Terminate, report timeout |
| Slot wait | 30 s | `WORKSPACE_SLOT_WAIT_SECONDS` | Report busy |
| `stdout` / `stderr` cap | 32 KiB / 8 KiB | `WORKSPACE_STDOUT_CAP_BYTES`, `WORKSPACE_STDERR_CAP_BYTES` | Truncate, continue |
| Total output cap | 50 MiB | `WORKSPACE_TOTAL_OUTPUT_CAP_BYTES` | Terminate |
| `import` / `export` timeout | 120 s | `WORKSPACE_FILE_TIMEOUT_SECONDS` | Terminate, report timeout |
| `view` timeout | 30 s (`workspace`), 60 s (`slim`) | `WORKSPACE_VIEW_TIMEOUT_SECONDS` | Terminate, report timeout |
| `view` image size | 1568 px longest edge, 5 MiB | fixed | Downscale & re-encode PNG/JPEG |
| `/work` retention | 7 days idle | `WORKSPACE_EXPIRE_SECONDS` | Delete |
| Staging single file | 100 MiB | `WORKSPACE_FILES_MAX_BYTES` | Reject (`413`) |
| Staging total quota | 5 GiB | `WORKSPACE_FILES_TOTAL_BYTES` | Reject new uploads (`507`) |
| Staging file TTL | 7 days | `WORKSPACE_FILES_EXPIRE_SECONDS` | Delete (`404`) |
| Upload stall timeout | 30 s | `WORKSPACE_FILES_STALL_SECONDS` | Abort (`408`) |

Pass overrides with `-e` to `docker run`. When increasing execution timeouts, raise the tool `timeout` in `weftline.yaml` too: it must exceed execution timeout + slot wait; the example uses `330s`. Also adjust Docker `--memory` and `--cpus` if increasing concurrency or per-session memory.

## Known Limitations

- **Staging file IDs**: Staging files are not bound to a session—any caller with a file ID and `WORKSPACE_FILES_TOKEN` (or any model that sees the ID in chat) can import it. Keep file IDs private.
- **Run-scoped vision**: Images returned by `view` are sent only during the current run (up to 10 images / 12 MiB per request) and retained in core's SQLite database (up to 5 MiB per image).

## Manual Verification

Start core and CLI per [README.md](../../README.md#quick-start) (add `WORKSPACE_URL=http://127.0.0.1:8003 --agent assistant-slim` for `workspace-slim`):

1. **Code execution**: Ask `Use Python to compute the sum of squares from 1 to 100`. Expect `338350`.
2. **Persistence**: Ask `Write "hello" to /work/hello.txt and print it`, then `Read /work/hello.txt`. Expect the file to persist.
3. **Session isolation**: Open a second chat with `--session other` and ask `Read /work/hello.txt`. Expect file not found.
4. **Container restart**: Run `docker restart weftline-workspace` (or `weftline-workspace-slim`), wait for the startup log line, and read `/work/hello.txt` in the original session. Expect the file to remain intact.
5. **File import/export**: With [skills](../skills/README.md) running, send:

   ```text
   /upload /tmp/cpu.csv
   Use cpu-report to plot the data and export a PNG
   ```

   Expect `/download <ID>` producing a valid PNG.
6. **Timeout**: Ask `Run an infinite loop with timeout_seconds=5`. Expect timeout after 5 seconds with `/work` preserved and other sessions unaffected.
