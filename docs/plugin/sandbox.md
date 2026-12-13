# Sandbox Architecture & Isolation

This document details how `workspace` and `workspace-slim` isolate untrusted model-generated code, their security boundaries, measured overhead, and known limitations. For setup and usage, see [workspace.md](workspace.md).

## Design Principles

- **Clean separation**: Agent loop, LLM credentials, permissions, approvals, and event logging stay in Weftline core. Sandboxes are standalone MCP servers that only execute code and serve `/files`.
- **Zero trust for executed code**: Model-generated code is always treated as untrusted. It has no network access, no visibility into server environment variables or files, and no access to other sessions.
- **Per-session `/work`**: `workspace` assigns one microVM per session; `workspace-slim` spawns a fresh jailed process per call mounted to that session's `/work`.

## Architecture

![Sandbox Isolation Architecture](../assets/sandbox-layers.svg)

### Repository File Map

| File | Responsibility |
|---|---|
| `plugins/workspace_common/files.py` | Staging store (`$MSB_HOME/files` or `/data/files`): quota reservation, atomic writes, filename sanitization, TTL expiry |
| `plugins/workspace_common/web.py` | Shared Bearer token auth, `/files` routes, response size caps |
| `plugins/workspace/server.py` | FastMCP server exposing `run`, `view`, `import`, `export` |
| `plugins/workspace/sandbox.py` | MicroVM lifecycle, execution, file transfer, image resize (sole consumer of `microsandbox` SDK) |
| `plugins/workspace/guest/Dockerfile`, `guest/ws-run` | Guest Linux image and command wrapper |
| `plugins/workspace/Dockerfile`, `build.sh` | Server image embedding the guest image |
| `plugins/workspace/test_workspace.py`, `test_e2e.py` | Live microVM tests and core+container E2E tests |
| `plugins/workspace-slim/server.py` | FastMCP server and `/files` for `workspace-slim` |
| `plugins/workspace-slim/sandbox.py` | Session directories, locking, process supervision, caps, file transfer, image view |
| `plugins/workspace-slim/jail.py` | Applies Landlock + seccomp + rlimits, then `exec`s Deno |
| `plugins/workspace-slim/launch.py` | Builds clean jail+Deno command line and runs startup self-check |
| `plugins/workspace-slim/runner.ts` | Pyodide runtime executing `run` and `view` |
| `plugins/workspace-slim/build.ts`, `packages.txt` | Unpacks, pre-compiles, and pins Pyodide packages |
| `plugins/workspace-slim/Dockerfile`, `build.sh` | `workspace-slim` container image |
| `plugins/workspace-slim/test_*.py` | Runtime, sandbox, server, and E2E tests |

## `workspace`: microVM Details

### Guest Environment

Built on pinned `python:3.12-slim-bookworm` via `microsandbox` 0.8.4 (`libkrun`):

- Python 3.12 with `pandas` 3.1.2, `scipy` 1.18.1, `matplotlib` 3.11.2, `tabulate` 0.10.0
- `git` 2.39.5, `ripgrep` 13.0.0
- Non-root user `agent` (`uid 1000`) with home and working directory `/work`
- `MPLBACKEND=Agg` for headless plotting

The server container runs as `uid 1000` with `--read-only` rootfs, `--cap-drop ALL`, and `no-new-privileges`.

### Verified Isolation Boundaries

- **No network**: Configured with `Network.none()`. Tests sending TCP, UDP, and DNS packets from inside the VM to a host-side listener deliver 0 packets and fail DNS resolution.
- **No host env or files**: Server-side canary environment variables and files are unreachable from inside the VM.
- **Per-session VM isolation**: Each session has its own rootfs and `/work`.
- **Non-root execution**: Commands run as `agent`; timeouts are enforced externally by the server.
- **Fault containment**: If a VM is OOM-killed inside the container, the server remains alive, reports the error, and boots a fresh VM on the next call.

### Known Limitations (`workspace`)

- **Non-root file I/O**: File import/export and `view` run as `agent` via `exec_stream` with isolated Python (`python3 -I`) rather than `microsandbox`'s `sb.fs` (which runs as root inside the VM and blocks on FIFOs). Measured 100 MB transfers take ~2–3 seconds; FIFOs, device nodes, and sparse bombs fail immediately.
- **Staging file IDs**: Staging files are not bound to a session—any caller with a file ID and `WORKSPACE_FILES_TOKEN` (or any model that sees the ID in chat) can import it. Keep file IDs private.
- **Run-scoped vision**: Images returned by `view` are sent only during the current run (up to 10 images / 12 MiB per request) and retained in core's SQLite database (up to 5 MiB per image).
- **`microsandbox` beta (0.8.4)**: Interrupting an SDK call mid-flight can leave stale locks; `sandbox.py` avoids cancelling SDK calls directly and cleans stale locks on startup.
- **Single server per `/msb` volume**: Startup lock cleanup assumes exclusive ownership. Do not open `/msb/db/msb.db` directly with Python `sqlite3` from the server process.
- **Shared host UID**: All VM processes run under `uid 1000` in the same container; a KVM escape would expose sibling VMs in that container.
- **Host clock dependency**: The 7-day idle expiry relies on host wall-clock time.
- **Requires `/dev/kvm`**: Hosts without KVM should use `workspace-slim`.

## `workspace-slim`: Defense-in-Depth Details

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

### Trade-offs vs. microVM

- **Shared kernel**: Relies on process-level kernel boundaries (Landlock + seccomp) rather than hardware virtualization.
- **Single UID (`1000`)**: Server and sandbox children share `uid 1000`; isolation relies on Landlock and seccomp rather than Unix UID separation.
- **Polling-based resource enforcement**: RSS (100 ms) and disk (250 ms) polling can tolerate brief spikes before container limits and `RLIMIT_FSIZE` (256 MiB) intervene.
- **Python only**: No shell, `subprocess`, or `multiprocessing`.
- **No symlinks & no-op `chmod`/`utime`**: `os.symlink` terminates the runner; `os.chmod` and `os.utime` succeed as no-ops so `shutil.copy` keeps working.
- **Pinned Pyodide packages**: Ships `pandas`, `scipy`, `matplotlib`, `tabulate`, `Pillow`, and `sqlite3`. To add packages, update `plugins/workspace-slim/packages.txt` with exact pinned versions (including transitive Pyodide dependencies) and rebuild.
- **Tested platform**: Verified on `x86_64` with Landlock ABI 7 (`aarch64` and ABI 1–6 fallbacks are implemented but not benchmarked here).
