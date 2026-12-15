# Core Testing Guide

This guide covers manual end-to-end verification and automated tests for Weftline core. For plugin-specific test suites, see [plugins/README.md](../plugins/README.md#plugin-automated-tests) and the README of each plugin.

## Manual Verification (Live Endpoint)

Start the four terminals from [README.md](../README.md#quick-start). Every step below uses a real LLM endpoint; proxies that buffer SSE responses will alter streaming and timeout behavior.

### 1. Streaming Output

In the CLI chat, enter:

```text
Hello, please introduce yourself in three sentences.
```

Expect text to stream incrementally, ending with the `>` prompt. If the entire reply appears at once, confirm your endpoint supports SSE and no proxy is buffering responses. Core emits `message.delta` immediately on each chunk.

### 2. Read-Only Tool Call (`demo.lookup`)

Enter:

```text
Check the status of billing
```

Expected output:

```text
[tool] demo.lookup {"service": "billing"}
[tool] demo.lookup ok: {"health": "slow", "replicas": 1, "service": "billing", "state": "degraded", "version": "v3.2.0"}
...
```

### 3. Approval Gate — Approve (`demo.deploy`)

Enter `deploy web v9`. Chat prints `[waiting for approval]` and the approval terminal displays the frozen tool arguments. Type `y` and press Enter—chat prints `[resumed]`, `demo.deploy` executes, and `demo_tools` logs `deploy #1: service=web version=v9`.

### 4. Approval Gate — Reject (`demo.deploy`)

Send `deploy web v9` again and enter `n too risky` in the approval terminal. Chat prints `[tool] demo.deploy blocked: too risky` and `demo_tools` executes nothing.

### 5. `kill -9` Core Mid-Response

Send a prompt that generates a long response (`Write a 200-word explanation of how SQLite WAL mode works.`). While streaming, kill core:

```bash
pgrep -af 'target/release/weftline --config examples/config/weftline.yaml'
kill -9 <PID>
```

Restart core in Terminal 2. Connected plugins reconnect automatically and the run resumes with a fresh `message_id` (earlier partial delta text remains on screen because `message.delta` is not persisted).

### 6. `kill -9` Core While Suspended for Approval

Send `deploy web v9`. Once the approval prompt appears, kill and restart core **before** answering. Type `y` once after reconnect—`demo.deploy` executes **exactly once**.

### 7. Steering

Send a prompt that produces a long response. While it streams, type another line. The CLI sends it with `when_busy: "steer"` and prints `[steered] added to the running answer`; the new input appears in the next turn of the same run.

### 8. Image Input (Optional)

Uncomment `vision: true` in `examples/config/weftline.yaml`, restart core, and run `/image path/to/image.png` in the CLI. Then type a question about the image and press Enter. The request model must accept OpenAI-format `image_url` input. Events, hooks, and logs show text markers only, never image bytes.

### Filing a Bug Report

Include `stderr` from core and plugins, any upstream LLM error response, and `./target/release/weftline --version`. Strip `.env`, tokens, API keys, endpoint URLs, and private prompts before sharing.

## Automated Core Tests

All automated core tests use local mock LLMs and make no external API calls:

```bash
cargo test --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

`--all-features` enables `test-hooks`, which `crates/weftline/tests/crash.rs` uses to `SIGKILL` the real binary before and after every SQLite transaction boundary. Never enable `test-hooks` in release builds.

`examples/config/weftline.yaml` is validated by `cargo test -p weftline --test config`.
