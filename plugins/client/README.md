# Python Client

Not a plugin. `plugins/client` is the library (`weftline-plugin`) that the Python plugins here use to talk to core.

| Module | Contents |
|---|---|
| `weftline_plugin.py` | `WeftlineClient`: WebSocket, JSON-RPC ids, reconnecting, subscriptions, and hook calls |
| `weftline_files.py` | `FileClient`: uploads to and downloads from a [workspace](../workspace_common/README.md#file-transfer) |

[Writing a Custom Plugin](../README.md#writing-a-custom-plugin) has a complete example.

## Installing

In this repository, a script refers to the folder in its `uv` header:

```toml
[tool.uv.sources]
weftline-plugin = { path = "../client", editable = true }
```

Elsewhere, use a release tag:

```toml
[tool.uv.sources]
weftline-plugin = { git = "https://github.com/lumewarp/weftline", subdirectory = "plugins/client", tag = "v0.1.1" }
```

Copying `weftline_plugin.py` next to your script also works; its only dependency is `websockets`.

## Behavior

- `run()` stays connected and reconnects after network errors. It returns only on `close()`, and raises `FatalError` for problems that a retry cannot fix, such as a wrong token.
- `subscribe()` is remembered and restored after every reconnect.
- `on_event` gets events one at a time, in order. Hook calls run in their own tasks.
- `request()` raises `WeftlineError` when core answers with an error, and `ConnectionLost` when the connection is gone.
- If a newer connection takes over a subscription or hook, the client stops instead of taking it back.

## Tests

```bash
uv run plugins/tests/test_plugins.py
uv run plugins/tests/test_cli_files.py
```
