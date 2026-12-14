# Browser Plugin

`plugins/browser` gives an agent a real web browser. It is a small MCP server in front of [camofox-browser](https://github.com/redf0x1/camofox-browser), a Firefox build with a REST API that returns pages as short accessibility snapshots instead of HTML.

```text
core ──MCP :8004──► plugins/browser ──REST :9377──► camofox container ──► web
      session_id  ─────────────────►  userId  ─────► own cookies and tabs
```

## Starting

`make up` starts both parts. To start them by hand, add a key to `.env` once:

```bash
echo "CAMOFOX_API_KEY=$(openssl rand -hex 24)" >> .env
```

Then run each in its own terminal (the image is about 3 GB):

```bash
make camofox
```

```bash
make browser
```

| Variable | Default | Description |
|---|---|---|
| `CAMOFOX_URL` | `http://127.0.0.1:9377` | Address of the camofox server |
| `CAMOFOX_API_KEY` | none | Key shared by the plugin and the camofox server |
| `BROWSER_PORT` | `8004` | Port of the MCP server; it only listens on `127.0.0.1` and has no token of its own |

## Tools

| Tool | What it does | `replay` |
|---|---|---|
| `browser.open` | Opens a URL in a new tab, or in `tab_id` | `unsafe` |
| `browser.snapshot` | Reads the page as text; `offset` continues a long page | `safe` |
| `browser.click` | Clicks the element with a `ref` such as `e12` | `unsafe` |
| `browser.type` | Fills a field; `submit` presses Enter | `unsafe` |
| `browser.scroll` | Scrolls, to load more items | `unsafe` |
| `browser.screenshot` | Returns a PNG; the model needs `vision: true` to see it | `safe` |

Every tool except `screenshot` returns a snapshot of up to 15,000 characters, which keeps it below core's 64 KiB limit. If an action went through but reading the page afterwards failed, the error says so, so that the model does not repeat the action.

Allow 150 seconds per tool in `weftline.yaml`: camofox gives each step up to 30 seconds, and `type` with `submit` takes four.

## Isolation

Bind `session_id` on **every** browser tool:

```yaml
browser.click:
  replay: unsafe
  timeout: 150s
  bind:
    session_id: core.session_id
```

The plugin passes it to camofox as `userId`, which has its own cookies, storage, and tabs. A tab opened by one session is "not found" for any other. Without the `bind`, the model could name another session.

To let one person stay logged in across conversations, bind a user key such as `cli.user_id` instead. All conversations of that person then share one browser.

`make camofox` keeps nothing after the container stops. To keep logins, mount a volume at `/home/node/.camofox`.

## Security

- **Pages are untrusted input.** A page can contain text written to steer the model. Take care with agents that can also reach private data, and gate the tools that act:

  ```yaml
  hooks:
    - plugin: approval
      point: tool.before
      mode: gate
      match: [browser.click, browser.type]
      on_failure: block
  ```

- **Private networks.** With `CAMOFOX_HOST=0.0.0.0`, as `make camofox` sets it, this camofox version refuses URLs that point to loopback, private, link-local, and cloud metadata addresses. Leave `CAMOFOX_ALLOW_PRIVATE_NETWORK` unset.
- **Other camofox builds.** `jo-inc/camofox-browser` has the same basic routes but is not tested here. It checks only that a URL is `http` or `https`, so block private networks with a firewall or a NetworkPolicy.

## Notes

- camofox closes idle sessions after 30 minutes. The next call then reports "Tab not found", and the model opens the page again.
- camofox also ends its own process after a longer idle time. `make camofox` sets `CAMOFOX_IDLE_EXIT_TIMEOUT_MS` to a year to prevent that; do the same in your own deployment, or use a restart policy.

## Tests

`test_browser.py` runs against a fake camofox server and needs no Docker:

```bash
uv run plugins/tests/test_browser.py
```
