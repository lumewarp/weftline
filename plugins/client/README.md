# Python Client

Not a plugin. `plugins/client` is the library (`weftline-plugin`) that the Python plugins here use to talk to core.

| Module | Contents |
|---|---|
| `weftline_plugin.py` | `WeftlineClient`: WebSocket, JSON-RPC ids, reconnecting, subscriptions, hook calls, and image uploads |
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
- `request()` raises `WeftlineError` when core answers with an error, and `ConnectionLost` when the connection is gone. A request made from inside a hook handler waits until the client is ready if core calls the hook before `initialize` finishes; other pre-ready requests still raise `ConnectionLost("not initialized")`.
- `upload_image(path_or_bytes, mime_type=None)` uploads one PNG, JPEG, or WebP image to `POST /v1/blobs` on the same host and port as the WebSocket URL (using the same Bearer token) and returns the `blob_id`. The type is detected from the first bytes, not the file name; `mime_type`, when given, must match the detected type, and images over 5 MiB are rejected before sending. Local file/type/size failures raise `OSError`/`ValueError`; core HTTP errors raise `WeftlineError` with core's `code`; connection failures raise `ConnectionLost`; timeouts raise `TimeoutError`. Redirects are refused rather than followed, so the plugin token is never sent to another host.
- If a newer connection takes over a subscription or hook, the client stops instead of taking it back.

## Tests

```bash
uv run plugins/tests/test_plugins.py
uv run plugins/tests/test_cli_files.py
```
