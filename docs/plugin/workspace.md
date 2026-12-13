# Workspace: Sandboxed Code Execution

Workspaces let agents run code, process files, and inspect generated charts inside isolated sandboxes. Both implementations are standalone MCP HTTP servers. This guide covers usage, setup, and limits; for architecture and isolation boundaries, see [sandbox.md](sandbox.md).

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

![Workspace File and Execution Flow](../assets/workspace-flow.svg)

## Building Images

Each release publishes both images, so you can pull one instead of building it:

```bash
docker pull ghcr.io/lumewarp/weftline-workspace-slim:latest
docker tag ghcr.io/lumewarp/weftline-workspace-slim:latest weftline-workspace-slim
```

To build from source, Docker and internet access are required at build time; no registry access is needed at runtime.

```bash
./plugins/workspace/build.sh
```

```bash
./plugins/workspace-slim/build.sh
```

- `workspace` builds both the Linux guest image and the server image (which embeds the guest image). First boot after a guest update takes ~9 seconds to load.
- `workspace-slim` downloads pinned Pyodide wheels, pre-compiles them, and bundles them into a ~547 MB image.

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

## Running

Load `.env` first. Workspaces can start before or after core; core reconnects automatically.

**`workspace` (KVM microVM):**

```bash
docker run -d --rm --name weftline-workspace \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
  -v weftline-workspace-msb:/msb \
  -e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN \
  -p 127.0.0.1:8001:8001 \
  weftline-workspace
```

**`workspace-slim` (Deno + Pyodide + Landlock + seccomp):**

```bash
docker run -d --rm --name weftline-workspace-slim \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m \
  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
  -v weftline-workspace-slim-data:/data \
  -e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN \
  -p 127.0.0.1:8003:8003 \
  weftline-workspace-slim
```

Verify startup with `docker logs`:

```text
workspace server: http://0.0.0.0:8001/mcp image=... files=enabled
workspace-slim server: http://0.0.0.0:8003/mcp data_dir=/data files=enabled
```

If `/dev/kvm` or Landlock is unavailable, the server logs `workspace startup error: ...` or `workspace-slim startup error: ...` and exits immediately rather than degrading isolation.

- **Persistent volumes**: `/msb` and `/data` preserve `/work` across container restarts. Dedicate one volume per server instance.
- **Graceful shutdown**: Stop with `docker stop` so in-flight work flushes cleanly (`docker kill` or `docker rm -f` may lose recent writes).
- **Hardening flags**: Keep `--read-only`, `--cap-drop ALL`, and `no-new-privileges`. `--group-add` grants `/dev/kvm` access without adding the user to the `kvm` group.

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

## Session Lifecycle

| Event | `workspace` | `workspace-slim` |
|---|---|---|
| First call | Boots new microVM (~0.9 s); response notes fresh workspace | Creates `/work`; response notes fresh workspace |
| Subsequent calls | Running VM: ~0.05 s; stopped VM: ~0.8 s | Fresh process per call (~1.5 s); Python memory state is not retained |
| Idle for 10 min | Stops VM; `/work` is preserved | N/A |
| Unused for 7 days | Deletes VM and `/work` | Deletes `/work` |
| > 4 concurrent sessions | Evicts least-recently-used idle VM, or waits up to 30 s | Queues up to 30 s |
| Overlapping call in same session | Terminates previous call first | Same |
| Timeout or cancel | Graceful VM stop; force-kills after 3 s (recent writes may be lost) | Kills process group; `/work` preserved |
| Container restart | `/work` preserved | `/work` preserved |

`workspace` returns as soon as the foreground command finishes without waiting for background processes.

## Limits and Environment Variables

Pass overrides via `-e` to `docker run`.

### Shared Limits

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

### `workspace`-Only Limits

| Limit | Default | Environment Variable | On Exceed |
|---|---|---|---|
| Concurrent running VMs | 4 | `WORKSPACE_MAX_VMS` | Evict idle VM or queue |
| VM memory | 1 GiB | `WORKSPACE_MEMORY_MIB` | OOM-kill inside VM |
| VM vCPUs | 1 | `WORKSPACE_VCPUS` | Throttled |
| VM disk | 2 GiB | `WORKSPACE_DISK_MIB` | Write error |
| Idle stop timeout | 10 min | `WORKSPACE_IDLE_SECONDS` | Stop VM, keep `/work` |

### `workspace-slim`-Only Limits

| Limit | Default | Environment Variable | On Exceed |
|---|---|---|---|
| Concurrent processes | 4 | `WORKSPACE_MAX_PROCESSES` | Queue |
| Python heap | 768 MiB | `WORKSPACE_PYTHON_MEMORY_MIB` | Python `MemoryError` |
| Process RSS | 1 GiB | `WORKSPACE_PROCESS_MEMORY_MIB` | Kill process group |
| `/work` disk size | 1 GiB | `WORKSPACE_SESSION_MAX_BYTES` | Kill; only deletions allowed until under cap |
| `/work` file count | 10,000 | `WORKSPACE_SESSION_MAX_FILES` | Kill, keep files |
| Single file size | 256 MiB | fixed | Kill, report reason |
| Threads | 64 | fixed | Kill |

When increasing execution timeouts, raise the tool `timeout` in `weftline.yaml` accordingly (it must exceed execution timeout + slot wait; the example uses `330s`). Also adjust Docker `--memory` and `--cpus` if increasing concurrency or per-session memory.

## Manual Verification

Start core and CLI per [README.md](../../README.md#quick-start) (add `WORKSPACE_URL=http://127.0.0.1:8003 --agent assistant-slim` for `workspace-slim`):

1. **Code execution**: Ask `Use Python to compute the sum of squares from 1 to 100`. Expect `338350`.
2. **Persistence**: Ask `Write "hello" to /work/hello.txt and print it`, then `Read /work/hello.txt`. Expect the file to persist.
3. **Session isolation**: Open a second chat with `--session other` and ask `Read /work/hello.txt`. Expect file not found.
4. **Container restart**: Run `docker restart weftline-workspace` (or `weftline-workspace-slim`), wait for the startup log line, and read `/work/hello.txt` in the original session. Expect the file to remain intact.
5. **File import/export**: With [skills](skills-and-context.md) running, send:

   ```text
   /upload /tmp/cpu.csv
   Use cpu-report to plot the data and export a PNG
   ```

   Expect `/download <ID>` producing a valid PNG.
6. **Timeout**: Ask `Run an infinite loop with timeout_seconds=5`. Expect timeout after 5 seconds with `/work` preserved and other sessions unaffected.

## Automated Tests

Build the images first. End-to-end tests launch the real core and containers (~40 s each) and clean up automatically:

```bash
cargo build --release
uv run plugins/workspace/test_e2e.py
uv run plugins/workspace-slim/test_e2e.py
```

Full `workspace` microVM suite (requires `/dev/kvm`, ~2 min):

```bash
docker run --rm --name weftline-workspace-test \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 4g --memory-swap 4g --pids-limit 512 --cpus 4 \
  -v weftline-workspace-test-msb:/msb \
  weftline-workspace python -m unittest -v /app/test_workspace.py
docker volume rm weftline-workspace-test-msb
```

Full `workspace-slim` suite (isolation, watchdog/limits, and MCP server, ~2 min):

```bash
for test in runtime sandbox server; do
  docker run --rm \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp:rw,size=256m \
    --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
    -v weftline-workspace-slim-test-data:/data \
    weftline-workspace-slim python -m unittest -v /app/test_$test.py
done
docker volume rm weftline-workspace-slim-test-data
```
