# Deployment & Operations

## Running Core with Docker

Each release publishes `ghcr.io/lumewarp/weftline` for `linux/amd64` and `linux/arm64`, tagged `X.Y.Z`, `X.Y`, and `latest`. Pre-releases only get their exact version. To build the image yourself instead:

```bash
docker build -t weftline .
```

Copy the example config and adjust `listen` and `database` for the container:

```bash
cp -r examples/config container-config
```

Update the `server` section in `container-config/weftline.yaml`:

```yaml
server:
  listen: 0.0.0.0:8787
  database: /data/weftline.sqlite
```

`127.0.0.1` inside a container is only reachable from within the container itself, so bind `0.0.0.0`. `/data` is the declared volume owned by `uid 10001`; `/etc/weftline` is mounted read-only. Mount the entire `container-config` directory so relative paths to `prompts/` remain valid.

Run the container:

```bash
docker run --rm -it \
  -p 127.0.0.1:8787:8787 \
  -v weftline-data:/data \
  -v "$PWD/container-config:/etc/weftline:ro" \
  --env-file .env \
  weftline
```

`WEFTLINE_CONFIG` is pre-set to `/etc/weftline/weftline.yaml` inside the image. If your LLM endpoint or MCP tool servers listen on the host loopback (`127.0.0.1`), pass `--network host` on Linux so the container can reach them directly.

Verify health:

```bash
curl http://127.0.0.1:8787/healthz
# {"status":"ok"}
```

### Copying Core into Another Image

The binary in the image is statically linked (musl), so it runs in any Linux image, glibc or musl, without the rest of this image. Copy it the way you would copy `uv`:

```dockerfile
COPY --from=ghcr.io/lumewarp/weftline:latest /usr/local/bin/weftline /usr/local/bin/weftline
```

Core reads CA certificates from the system to verify HTTPS model endpoints and tool servers. If it finds none, it stops at startup with `cannot build LLM client: failed to build HTTP client: builder error`. Images such as `alpine`, `python:*-slim`, and `gcr.io/distroless/static` already include them; `debian:*-slim` and `ubuntu` do not, so install them:

```dockerfile
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
```

To trust your own CA, add it to the system store of the image (`update-ca-certificates`), or point `SSL_CERT_FILE` at a PEM bundle (or `SSL_CERT_DIR` at a directory of certificates). Core then uses those instead of the system store, so put the public CAs in the bundle too if you still need them.

Docker picks the binary for your architecture (`linux/amd64` or `linux/arm64`). The same image serves both uses: run it as core as shown above, or copy the binary out of it. Both use the same static binary.

### Operational Notes

- **Terminate TLS in front of core.** Core does not serve TLS directly, while plugin tokens travel in `Authorization` headers. Place port `8787` behind a TLS-terminating reverse proxy before exposing it outside localhost.
- **One core instance per SQLite database.** SQLite allows a single writer. In Kubernetes, use `replicas: 1` with `strategy.type: Recreate` (never `RollingUpdate`) so two core processes never write concurrently.
- **Volume permissions.** Docker named volumes inherit `/data` ownership (`uid 10001`). If you use a host bind mount instead, ensure `uid 10001` has write access.
- **Non-root container.** Core runs as `uid 10001`, not root.

## Upgrading

New SQLite migrations run automatically at the first start of a newer core. Migration `0004` rebuilds the `events` table, so starting a large database can take a while. Back up the database (and any `-wal`/`-shm` files) first. Once a newer core has started, older versions cannot open the database.

If a plugin subscribes without a `types` filter, it now receives the new event types `model.completed`, `session.reset`, and `run.steered`. `session.reset` has `run_id: null` and no `metadata`. Subscribers should allow a null `run_id` and ignore unknown event types; see [protocol.md](protocol.md#5-subscribe) for their payloads.

## Releasing

Run this from a clean `main`. It sets the version in `Cargo.toml`, `Cargo.lock`, and the Python client, then commits and tags. Nothing is pushed:

```bash
scripts/release.sh 0.2.0
```

Pushing `main` and then the tag starts `.github/workflows/release.yml`. It checks the versions, runs the full CI, builds and tests the three images (`weftline`, `weftline-workspace`, `weftline-workspace-slim`), and only then publishes them and the GitHub release:

```bash
git push origin main && git push origin v0.2.0
```

`.github/workflows/images.yml` runs the same image builds and tests, without publishing, when their files change. The end-to-end suites of both workspaces are not part of CI; run `make test-e2e` before a release that changes `plugins/workspace*`.

## Logging

Core writes structured logs to `stderr`. Every step of a run shares the same `run_id` for correlation:

| Log Message | Meaning |
|---|---|
| `run accepted` / `run started` | Persisted to SQLite / started executing (delta is queue wait time) |
| `model replied` | One LLM turn completed: latency, time-to-first-token, tool call count, and token usage (when reported by the endpoint) |
| `model request failed; retrying` | Transient LLM error; core will retry up to `max_retries` |
| `calling tool` / `tool finished` | MCP tool invocation started / finished |
| `tool not run` | Tool call skipped (blocked by hook or unknown tool) |
| `run suspended until the plugin decides` / `hook decided` | Gate hook suspended the run / resolved |
| `run steered` | A message joined an active run via `when_busy: "steer"` |
| `session reset` | Session history boundary and stored `model.before` replacement cleared |
| `blob uploaded` | Image blob stored: blob id, plugin, MIME type, size |
| `run completed` / `run failed` / `run cancelled` | Terminal run state |

Logs never include conversation content, tool arguments, tool outputs, or API keys. The only exception is upstream error text returned by the model endpoint, which appears verbatim in `reason`.

To inspect detailed timing (such as concurrency wait before each LLM call):

```bash
RUST_LOG=info,weftline=debug,rmcp=off ./target/release/weftline --config examples/config/weftline.yaml
```

## Crash Recovery Guarantees

To test crash recovery yourself, see [testing.md](testing.md#5-kill--9-core-mid-response).

![Core Restart and Crash Recovery](assets/crash-recovery.svg)

| State at Crash | Behavior After Restart |
|---|---|
| `run.start` acknowledged | Persisted in SQLite before replying; resumes in original queue order without duplicate execution. |
| Mid-LLM response | Re-queries the model with a new `message_id`; the previous partial delta stream will never complete. |
| `model.before` replacement | Replacement and answered mark commit atomically. Before that commit, core asks the hook again with the same `hook_id`; after it, core reuses the stored answer. |
| Steered message delivery | One transaction assigns the turn and emits `run.steered`. A committed delivery is never repeated or renumbered; pending messages wait for the next turn. |
| `tool.started` written, no result (`replay: unsafe`) | Does not re-run; records outcome `unknown` and informs the model that the action may have already taken effect. |
| `tool.started` written, no result (`replay: safe`) | Re-runs with the same `call_id`; tools should deduplicate on `call_id`. |
| Suspended on gate hook | Decision state lives in SQLite and survives core restarts. Hooks past `expires_at` resolve as `block`. |
| Event subscriptions | Resumes from the event after the last `events.ack` (at-least-once delivery). |
| `cancelling` run | Completes cancellation cleanly. |

`unsafe` tool calls are **at-most-once**: core writes `tool.started` before sending the MCP request and never replays it after a crash (if core crashes before sending, it executes zero times). `safe` tool calls are **at-least-once**, so tools must deduplicate using `weftline/call_id`.

Both `hook.call` and subscribed `event` deliveries are **at-least-once**. Plugins must deduplicate by `hook_id` and `cursor`, and acknowledge only after processing.

### What Is Not Persisted

- **`message.delta`**: Ephemeral streaming chunks are not written to SQLite and are not replayed after reconnect.
- **In-memory plugin state**: Plugins manage their own persistence across restarts.
- **In-memory MCP server state**: Tool servers are responsible for their own durability across restarts.

Recovery is verified against `SIGKILL` (including automated crash-point tests around every SQLite transaction); sudden power loss is not tested.
