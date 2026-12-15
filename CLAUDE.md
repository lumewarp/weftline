# Weftline

Weftline is the kernel of an agent harness: everything that can be removed has been removed, and what is left is what breaks when you take it out. Judge every change against that sentence.

## Does it belong in core?

Ask in this order:

1. **Can it be built as a plugin today without breaking a guarantee?** Build it as a plugin. Do not touch core.
2. **Is it impossible only because an interface is missing?** Add the smallest general interface, not the feature. Example: do not add summarization to core; let a plugin supply the history.
3. **Would a guarantee break if it lived outside?** Then it belongs in core. Name the guarantee in the commit message or plan.

"Convenient", "other harnesses have it" and "most users want it" are not reasons to put something in core. Policy (what to remember, whom to ask, how to talk) goes outside; mechanism (persist, freeze, order, isolate, resume) stays inside. If a request would put a feature in core, say so and propose the plugin or interface instead.

Removing something from core is progress when the guarantees still hold.

Known misfit: history trimming (`history_runs`, halving on overflow) is policy that lives in core. A `model.before` plugin can replace earlier conversation completely; core still applies `history_runs` before hooks see history and halves on overflow as the fallback when no plugin answers. Do not build more on top of it.

## Guarantees that must not break

- State is committed to SQLite before core replies or acts on it.
- `tool.started` is committed before the MCP request is sent. An `unsafe` call is never sent twice; a lost result is recorded as `unknown`.
- Arguments are frozen before the first gate hook. What is approved is what runs.
- A stored `model.before` replacement commits with the hook's answer and never changes stored turns or events.
- An accepted steered message is delivered once or stays in history.
- Image bytes never appear in events, hooks, or logs.
- The model sees only allow-listed tools and never sees or sets bound parameters.
- A plugin can reach only its own sessions and runs; anything else is `not_found`. The one exception is `hook.read`: a configured `model.before` hook can read the conversation while its call is open.
- One run at a time per session, in order. Exactly one terminal event per run, and nothing after it.
- Plugin identity comes only from the token.
- Logs never contain conversation content, tool arguments, tool output or keys. The one exception is error text from the model endpoint.

## Layout

- `docs/protocol.md`: the specification. Code and spec change together.
- `crates/weftline/src/`: core. `types`, `settings` and `ports` are the contract between modules; other modules depend on those, not on each other. `app.rs` wires them together.
- `crates/weftline/migrations/`: SQLite schema. Add a new file; never edit a released one.
- `crates/testkit/`: fake LLM and MCP servers for tests.
- `plugins/`: examples that show the interfaces are enough. Core must not know any of them by name. Each has its own folder with a README; `plugins/README.md` lists them. `client` (Python client), `workspace_common` (shared by both workspaces) and `tests` are not plugins.
- `examples/config/`: the example setup; a core test validates it.

## Working on it

```bash
make test        # fmt, clippy, core tests, plugin tests
make test-e2e    # both sandboxes; needs Docker and KVM, is not in CI
```

Run one core suite with `cargo test -p weftline --all-features --test <name>`.

- Tests use local fake LLMs. Never call a real endpoint from a test.
- A new or changed SQLite transaction needs `fault::point` calls around its commit and a case in `crates/weftline/tests/crash.rs`. `test-hooks` is for tests only, never for a release build.
- Reserved features are rejected (`invalid` on the protocol, or a configuration error) and never fall back silently.
- Plugins are single-file `uv` scripts that declare their own dependencies. A new plugin gets its own folder under `plugins/`, a `README.md` (what it does, how to start it, environment variables, tests) and a row in `plugins/README.md`. Keep plugin docs and images there, not in `docs/`, which is for core. Its test goes into both `Makefile` and `.github/workflows/ci.yml`.
- Run `make test-e2e` before a release that changes `plugins/workspace*`.
- Write docs in plain English. Describe what works now, and mark what is reserved.
- Commit subjects are one imperative sentence without a prefix, like `Add a skills plugin`. `scripts/release.sh` makes release commits and tags.
