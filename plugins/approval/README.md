# Approval Plugin

`plugins/approval` asks a person at a terminal before a tool runs. It is a `tool.before` gate hook: it suspends the run, shows the frozen arguments, and resolves the hook with the answer.

## Starting

With `.env` loaded, in a terminal of its own:

```bash
uv run plugins/approval/approval.py
```

## Choosing What Needs Approval

`weftline.yaml` decides, not the plugin. List the tools under the agent's hook:

```yaml
hooks:
  - plugin: approval
    point: tool.before
    mode: gate
    match: [demo.deploy]
    timeout: 5s
    on_failure: block
```

With `on_failure: block`, these tools cannot run while the plugin is offline.

## Answering

For each request the terminal shows the agent, tool, arguments, bound parameters, and expiry time.

| Input | Result |
|---|---|
| `y` | The tool runs with exactly the arguments shown |
| `n <reason>` | The tool is blocked and the model is told the reason |
| Anything else | The tool is blocked |

- Requests are shown one at a time. Anything typed before a request appears is discarded, so an early `y` cannot approve it.
- A request expires after one hour and then counts as blocked.
- Open requests are saved before the run is suspended, so restarting core or the plugin loses none.
- Anyone who can type in this terminal can approve. The plugin does not check who they are.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `APPROVAL_PLUGIN_TOKEN` | required | Must match `plugins.approval.token` in `weftline.yaml` |
| `APPROVAL_STATE` | `.weftline-approval.json` | File for open requests; contains tool arguments, readable only by its owner |
| `APPROVAL_BY` | `terminal` | Name recorded as the approver |
| `WEFTLINE_URL` | `ws://127.0.0.1:8787/plugin/v1` | Core WebSocket endpoint |

## Tests

```bash
uv run plugins/tests/test_plugins.py
```

[testing.md](../../docs/testing.md#3-approval-gate--approve-demodeploy) has manual steps, including killing core while a request is open.
