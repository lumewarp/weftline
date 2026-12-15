# Workspace Plugin

`plugins/workspace` is an MCP server that gives each session its own KVM microVM: a full Linux with a shell, Python 3.12, git, and ripgrep, without network access. It needs `/dev/kvm`; on hosts without it, use [`workspace-slim`](../workspace-slim/README.md).

![Sandbox Isolation Architecture](../workspace_common/assets/sandbox-layers.svg)

The tools, tokens, file transfer, and shared limits are the same for both sandboxes and are described in [workspace_common](../workspace_common/README.md), along with how to choose between them.

## Building the Image

Each release publishes the image, so you can pull it instead of building it:

```bash
docker pull ghcr.io/lumewarp/weftline-workspace:latest
docker tag ghcr.io/lumewarp/weftline-workspace:latest weftline-workspace
```

To build from source, Docker and internet access are required at build time; no registry access is needed at runtime.

```bash
./plugins/workspace/build.sh
```

The script builds the Linux guest image and the server image that embeds it. The first boot after a guest update takes ~9 seconds to load.

## Running

Set the [tokens](../workspace_common/README.md#authentication-tokens) and load `.env` first. The server can start before or after core; core reconnects automatically.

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

Verify startup with `docker logs`:

```text
workspace server: http://0.0.0.0:8001/mcp image=... files=enabled
```

If `/dev/kvm` is unavailable, the server logs `workspace startup error: ...` and exits immediately rather than degrading isolation.

- **Persistent volume**: `/msb` preserves `/work` across container restarts. Dedicate one volume per server instance.
- **Graceful shutdown**: Stop with `docker stop` so in-flight work flushes cleanly (`docker kill` or `docker rm -f` may lose recent writes).
- **Hardening flags**: Keep `--read-only`, `--cap-drop ALL`, and `no-new-privileges`. `--group-add` grants `/dev/kvm` access without adding the user to the `kvm` group.

## Session Lifecycle

| Event | What happens |
|---|---|
| First call | Boots new microVM (~0.9 s); response notes fresh workspace |
| Subsequent calls | Running VM: ~0.05 s; stopped VM: ~0.8 s |
| Idle for 10 min | Stops VM; `/work` is preserved |
| Unused for 7 days | Deletes VM and `/work` |
| > 4 concurrent sessions | Evicts least-recently-used idle VM, or waits up to 30 s |
| Overlapping call in same session | Terminates previous call first |
| Timeout or cancel | Graceful VM stop; force-kills after 3 s (recent writes may be lost) |
| Container restart | `/work` preserved |

`run` returns as soon as the foreground command finishes, without waiting for background processes.

## Limits

These come on top of the [shared limits](../workspace_common/README.md#shared-limits).

| Limit | Default | Environment Variable | On Exceed |
|---|---|---|---|
| Concurrent running VMs | 4 | `WORKSPACE_MAX_VMS` | Evict idle VM or queue |
| VM memory | 1 GiB | `WORKSPACE_MEMORY_MIB` | OOM-kill inside VM |
| VM vCPUs | 1 | `WORKSPACE_VCPUS` | Throttled |
| VM disk | 2 GiB | `WORKSPACE_DISK_MIB` | Write error |
| Idle stop timeout | 10 min | `WORKSPACE_IDLE_SECONDS` | Stop VM, keep `/work` |

## Guest Environment

Built on pinned `python:3.12-slim-bookworm` via `microsandbox` 0.8.4 (`libkrun`):

- Python 3.12 with `pandas` 3.1.2, `scipy` 1.18.1, `matplotlib` 3.11.2, `tabulate` 0.10.0
- `git` 2.39.5, `ripgrep` 13.0.0
- Non-root user `agent` (`uid 1000`) with home and working directory `/work`
- `MPLBACKEND=Agg` for headless plotting

The server container runs as `uid 1000` with `--read-only` rootfs, `--cap-drop ALL`, and `no-new-privileges`.

## Isolation

- **No network**: Configured with `Network.none()`. Tests sending TCP, UDP, and DNS packets from inside the VM to a host-side listener deliver 0 packets and fail DNS resolution.
- **No host env or files**: Server-side canary environment variables and files are unreachable from inside the VM.
- **Per-session VM isolation**: Each session has its own rootfs and `/work`.
- **Non-root execution**: Commands run as `agent`; timeouts are enforced externally by the server.
- **Fault containment**: If a VM is OOM-killed inside the container, the server remains alive, reports the error, and boots a fresh VM on the next call.

## Known Limitations

- **Non-root file I/O**: File import/export and `view` run as `agent` via `exec_stream` with isolated Python (`python3 -I`) rather than `microsandbox`'s `sb.fs` (which runs as root inside the VM and blocks on FIFOs). Measured 100 MB transfers take ~2–3 seconds; FIFOs, device nodes, and sparse bombs fail immediately.
- **`microsandbox` beta (0.8.4)**: Interrupting an SDK call mid-flight can leave stale locks; `sandbox.py` avoids cancelling SDK calls directly and cleans stale locks on startup.
- **Single server per `/msb` volume**: Startup lock cleanup assumes exclusive ownership. Do not open `/msb/db/msb.db` directly with Python `sqlite3` from the server process.
- **Shared host UID**: All VM processes run under `uid 1000` in the same container; a KVM escape would expose sibling VMs in that container.
- **Host clock dependency**: The 7-day idle expiry relies on host wall-clock time.
- **Requires `/dev/kvm`**: Hosts without KVM should use `workspace-slim`.

## Files

| File | Responsibility |
|---|---|
| `server.py` | FastMCP server exposing `run`, `view`, `import`, `export` |
| `sandbox.py` | MicroVM lifecycle, execution, file transfer, image resize (sole consumer of `microsandbox` SDK) |
| `guest/Dockerfile`, `guest/ws-run` | Guest Linux image and command wrapper |
| `Dockerfile`, `build.sh` | Server image embedding the guest image |
| `test_workspace.py`, `test_e2e.py` | Live microVM tests and core+container E2E tests |

## Tests

Build the image first. The end-to-end test starts the real core and container (~40 s) and cleans up after itself:

```bash
cargo build --release
uv run plugins/workspace/test_e2e.py
```

Full microVM suite (requires `/dev/kvm`, ~2 min):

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
