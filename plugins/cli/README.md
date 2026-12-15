# CLI Plugin

`plugins/cli` is an interactive chat in the terminal. It uses **Trigger** to start runs and **Subscribe** to show streamed text, tool calls, and approvals.

## Starting

With `.env` loaded:

```bash
uv run plugins/cli/cli_chat.py --agent assistant
```

| Option | Default | Description |
|---|---|---|
| `--agent` | `assistant` | Agent to talk to; must be listed under `plugins.cli.agents` |
| `--session` | `default` | Conversation name; use another name for a separate history |
| `--user` | OS login name | Sent as `cli.user_id`, which the [context plugin](../context/README.md) uses to find `USER.md` |

## Commands

| Input | Effect |
|---|---|
| `/upload <file>` | Upload a file and attach it to the next message |
| `/download <ID> [dest]` | Download a file that the agent exported; never overwrites |
| `/reset` | Clear the session history |
| `/quit` | Exit |
| `Ctrl-C` | Cancel the active file transfer, else the active run, else quit |

`/upload` and `/download` need a [workspace](../workspace_common/README.md#file-transfer) and `WORKSPACE_FILES_TOKEN`.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `CLI_PLUGIN_TOKEN` | required | Must match `plugins.cli.token` in `weftline.yaml` |
| `WEFTLINE_URL` | `ws://127.0.0.1:8787/plugin/v1` | Core WebSocket endpoint |
| `WORKSPACE_FILES_TOKEN` | none | Enables file transfer |
| `WORKSPACE_URL` | `http://127.0.0.1:8001` | Workspace server; use port `8003` for `workspace-slim` |

## Files

| File | Responsibility |
|---|---|
| `cli_chat.py` | Chat loop, run control, and event display |
| `cli_files.py` | `/upload` and `/download` |
| `terminal.py` | Line input and safe output |

## Tests

```bash
uv run plugins/tests/test_plugins.py
uv run plugins/tests/test_cli_files.py
```
