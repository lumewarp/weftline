# CLI Plugin

`plugins/cli` is an interactive chat in the terminal. It uses **Trigger** to start runs and **Subscribe** to show streamed text, tool calls, and approvals. Each message is sent with `when_busy: "steer"`: while a run is active, the line joins that run; when nothing is running, it starts one as before.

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
| `/image <file>` | Upload an image (PNG, JPEG, or WebP, up to 5 MiB) and attach it to the next message; up to 10 images |
| `/download <ID> [dest]` | Download a file that the agent exported; never overwrites |
| `/reset` | Clear the session history |
| `/quit` | Exit |
| `Ctrl-C` | Cancel the active file or image transfer, else the active run, else quit |

`/upload` and `/download` need a [workspace](../workspace_common/README.md#file-transfer) and `WORKSPACE_FILES_TOKEN`.

## Images

`/image <path>` uploads an image and attaches it to the next message; repeat it up to 10 times. Paths may be quoted and may start with `~`, and each successful command prints `[image] <name> (<size>) is attached to your next message`. The next message sends its text first and then the images in attachment order. When images are attached, pressing Enter on an empty line sends them without text; an empty line with no images is still ignored. `/reset` leaves attached images and files for the next message, and `/quit` exits without sending them. Ctrl-C cancels an image upload in progress (`[image] transfer cancelled`).

If core refuses a message that has images with `invalid` (for example when the model has `vision: false`) or `not_found` (for example an expired blob), the CLI prints `[image] message not sent (...)`; the images from that message are dropped. Nothing is sent in its place: the CLI shows your text again, so you can send it without the images or attach them once more. Other start errors keep attached files and images for the next attempt as before.

## Steering

A line typed while a run is active is added to that run. Core includes it in the next model request and the CLI prints `[steered] added to the running answer` when the `run.steered` event arrives, so the notice appears once, after the current turn's text and tool lines rather than splitting a streaming answer. If core cannot steer and queues a new run (`steered: false`), the CLI behaves as before and prints no steering line.

Ctrl-C still cancels an active transfer, else the active run, else pending requests, else quits. If Ctrl-C is pressed while a steered message is still unconfirmed and the reply says it joined an existing active run, the CLI does not cancel that run; it only cancels a run that the pending message itself started.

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
| `cli_files.py` | `/upload`, `/download`, and `/image` |
| `terminal.py` | Line input and safe output |

## Tests

```bash
uv run plugins/tests/test_plugins.py
uv run plugins/tests/test_cli_files.py
```
