# Workspace Slim Plugin

`plugins/workspace-slim` is an MCP server that runs Python for an agent on hosts without KVM. Every call gets a fresh process, jailed by Deno permissions, Landlock, and seccomp, without network access. It needs Linux with Landlock (kernel 5.13+). Where `/dev/kvm` is available, [`workspace`](../workspace/README.md) isolates more strongly.

![Sandbox Isolation Architecture](../workspace_common/assets/sandbox-layers.svg)

The tools, tokens, file transfer, and shared limits are the same for both sandboxes and are described in [workspace_common](../workspace_common/README.md), along with how to choose between them.

## Building the Image

Each release publishes the image, so you can pull it instead of building it:

```bash
docker pull ghcr.io/lumewarp/weftline-workspace-slim:latest
docker tag ghcr.io/lumewarp/weftline-workspace-slim:latest weftline-workspace-slim
```

To build from source, Docker and internet access are required at build time; no registry access is needed at runtime.

```bash
./plugins/workspace-slim/build.sh
```

The script downloads pinned Pyodide wheels, pre-compiles them, and bundles them into a ~547 MB image.

## Running

Set the [tokens](../workspace_common/README.md#authentication-tokens) and load `.env` first. The server can start before or after core; core reconnects automatically.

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
workspace-slim server: http://0.0.0.0:8003/mcp data_dir=/data files=enabled
```

If Landlock is unavailable, the server logs `workspace-slim startup error: ...` and exits immediately rather than degrading isolation.

- **Persistent volume**: `/data` preserves `/work` across container restarts. Dedicate one volume per server instance.
- **Graceful shutdown**: Stop with `docker stop` so in-flight work flushes cleanly (`docker kill` or `docker rm -f` may lose recent writes).
- **Hardening flags**: Keep `--read-only`, `--cap-drop ALL`, and `no-new-privileges`.

## Session Lifecycle

| Event | What happens |
|---|---|
| First call | Creates `/work`; response notes fresh workspace |
| Subsequent calls | Fresh process per call (~1.5 s); Python memory state is not retained |
| Unused for 7 days | Deletes `/work` |
| > 4 concurrent sessions | Queues up to 30 s |
| Overlapping call in same session | Terminates previous call first |
| Timeout or cancel | Kills process group; `/work` preserved |
| Container restart | `/work` preserved |

## Limits

These come on top of the [shared limits](../workspace_common/README.md#shared-limits).

| Limit | Default | Environment Variable | On Exceed |
|---|---|---|---|
| Concurrent processes | 4 | `WORKSPACE_MAX_PROCESSES` | Queue |
| Python heap | 768 MiB | `WORKSPACE_PYTHON_MEMORY_MIB` | Python `MemoryError` |
| Process RSS | 1 GiB | `WORKSPACE_PROCESS_MEMORY_MIB` | Kill process group |
| `/work` disk size | 1 GiB | `WORKSPACE_SESSION_MAX_BYTES` | Kill; only deletions allowed until under cap |
| `/work` file count | 10,000 | `WORKSPACE_SESSION_MAX_FILES` | Kill, keep files |
| Single file size | 256 MiB | fixed | Kill, report reason |
| Threads | 64 | fixed | Kill |

## Isolation

### Three Isolation Layers

| Layer | Enforces | Gaps Covered by Other Layers |
|---|---|---|
| **Deno permissions** | Read-only `/site` & `/deno-dir`; read-write session `/work` & run dir; no network; no `--allow-run` | Deno follows pre-existing symlinks outside allowed paths |
| **Linux Landlock** | Kernel-enforced filesystem allow-list; TCP bind/connect (ABI 4+); abstract Unix sockets & signals (ABI 6+) | Older kernels omit newer ABIs; pathname Unix sockets remain reachable in ABI 7 |
| **seccomp-bpf** | Restricts sockets to `AF_UNIX`; blocks `connect`, `bind`, `ptrace`, `mount`, `unshare`, `bpf`, `io_uring_*`, cross-process signals, rlimit/priority changes, SysV IPC; stubs `chmod`/utimes as no-op | Denylist rather than full syscall allow-list; update `jail.py` for new syscalls |

At startup, `launch.py` executes a live self-check and refuses to start if Landlock or seccomp is not active.

### Per-Call Execution Flow

1. `sandbox.py` creates a fresh `0700` run directory, passes the request via `stdin`, and spawns a new process group (`start_new_session=True`) with `cwd` set to the session's `/work`.
2. `jail.py` closes inherited file descriptors, sets `oom_score_adj=500`, disables core dumps, sets `RLIMIT_FSIZE=256 MiB` and max 512 open files, applies Landlock and seccomp, and `exec`s Deno.
3. `runner.ts` strips web storage globals, mounts `/work` and `/site`, configures `MPLBACKEND=Agg`, and runs the Python code in Pyodide.
4. `sandbox.py` supervises via `pidfd`, polling process-group RSS every 100 ms and disk usage every 250 ms. Any timeout, cap violation, or cancellation kills the entire process group.
5. `sandbox.py` reads `result.json` with `O_NOFOLLOW`, validates size and schema, and deletes the run directory.

Because every call starts a fresh process, Python variables, imports, and threads never carry over—only files in `/work` persist.

### Storage Layout

- Session data: `/data/sessions/<sha256(session_id)>/work` (`0700`) plus `last_used`
- Per-call scratch: `/data/runs/run-<hex>` (deleted on completion)
- Upload staging: `/data/files`
- Exclusive server lock: `/data/.server.lock`

`/data` is the sole persistent writable path; `/app`, `/site`, and `/deno-dir` are root-owned read-only paths.

### Measured Overhead

Measured on `x86_64`, Linux 6.18, Landlock ABI 7, 4 vCPUs (hardened container):

| Workload | Wall Time | Peak RSS |
|---|---:|---:|
| `1 + 1` | 1.52 s | 169 MiB |
| `pandas` CSV read/write | 2.71 s | 353 MiB |
| `pandas` + `scipy` + `matplotlib` plot | 5.08 s | 613 MiB |

Idle server RSS is ~59 MiB (~61 MiB under 4 concurrent `pandas` runs alongside the 4 Deno child processes). Image size is ~547 MB.

### Trade-offs Compared with `workspace`

- **Shared kernel**: Relies on process-level kernel boundaries (Landlock + seccomp) rather than hardware virtualization.
- **Single UID (`1000`)**: Server and sandbox children share `uid 1000`; isolation relies on Landlock and seccomp rather than Unix UID separation.
- **Polling-based resource enforcement**: RSS (100 ms) and disk (250 ms) polling can tolerate brief spikes before container limits and `RLIMIT_FSIZE` (256 MiB) intervene.
- **Python only**: No shell, `subprocess`, or `multiprocessing`.
- **No symlinks & no-op `chmod`/`utime`**: `os.symlink` terminates the runner; `os.chmod` and `os.utime` succeed as no-ops so `shutil.copy` keeps working.
- **Pinned Pyodide packages**: Ships `pandas`, `scipy`, `matplotlib`, `tabulate`, `Pillow`, and `sqlite3`. To add packages, update `packages.txt` with exact pinned versions (including transitive Pyodide dependencies) and rebuild.
- **Tested platform**: Verified on `x86_64` with Landlock ABI 7 (`aarch64` and ABI 1–6 fallbacks are implemented but not benchmarked here).

## Files

| File | Responsibility |
|---|---|
| `server.py` | FastMCP server and `/files` for `workspace-slim` |
| `sandbox.py` | Session directories, locking, process supervision, caps, file transfer, image view |
| `jail.py` | Applies Landlock + seccomp + rlimits, then `exec`s Deno |
| `launch.py` | Builds clean jail+Deno command line and runs startup self-check |
| `runner.ts` | Pyodide runtime executing `run` and `view` |
| `build.ts`, `packages.txt` | Unpacks, pre-compiles, and pins Pyodide packages |
| `Dockerfile`, `build.sh` | `workspace-slim` container image |
| `test_*.py` | Runtime, sandbox, server, and E2E tests |

## Tests

Build the image first. The end-to-end test starts the real core and container (~40 s) and cleans up after itself:

```bash
cargo build --release
uv run plugins/workspace-slim/test_e2e.py
```

Full suite (isolation, watchdog and limits, and MCP server, ~2 min):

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
