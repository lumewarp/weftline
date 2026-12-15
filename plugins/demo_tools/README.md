# Demo Tools Plugin

`plugins/demo_tools` is the smallest useful tool plugin: a plain MCP server that knows nothing about Weftline. The quick start uses it to show a read-only tool and one that needs approval.

## Starting

```bash
uv run plugins/demo_tools/demo_tools.py
```

It listens on `http://127.0.0.1:8000/mcp`. Set `DEMO_PORT` to use another port.

## Tools

| Tool | What it does | `replay` in the example |
|---|---|---|
| `demo.lookup` | Returns the made-up state of `api`, `web`, or `billing` | `safe` |
| `demo.deploy` | Changes that state and prints one line per execution | `unsafe`, behind [approval](../approval/README.md) |

State is kept in memory and is lost on restart. The line that `deploy` prints shows how many times it really ran, which is how [testing.md](../../docs/testing.md) checks that a crash does not repeat it.

## Tests

```bash
uv run plugins/tests/test_plugins.py
```
