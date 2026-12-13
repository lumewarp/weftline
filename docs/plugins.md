# 寫自己的 plugin

Plugin 協定在 [protocol.md](protocol.md)。Python 的 client 在 [plugins/client](../plugins/client)，它處理 WebSocket、JSON-RPC id、重連、事件與 hook 呼叫。每個 plugin 各有一個資料夾，在檔案開頭用 `[tool.uv.sources]` 引用這個 client。如果 plugin 不在這個 repo，把 `rosetta_plugin.py` 複製到旁邊也可以。

先在設定的 `plugins` 加上：

```yaml
plugins:
  # 加在既有的 cli、approval、context 旁邊，縮排對齊
  hello:
    token: ${HELLO_PLUGIN_TOKEN}
    allow: [trigger, subscribe]
    agents: [assistant]
```

產生 token，重新載入 `.env` 並重啟 core：

```bash
echo "HELLO_PLUGIN_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

建立 `plugins/hello/hello.py`：

```python
#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["rosetta-plugin"]
#
# [tool.uv.sources]
# rosetta-plugin = { path = "../client", editable = true }
# ///
import asyncio, os
from rosetta_plugin import RosettaClient

seen = -1
REQUEST_ID = os.urandom(8).hex()  # 重連時重送同一個 ID，core 不會再跑一次

async def main():
    async def on_event(e):
        global seen
        if e["cursor"] <= seen: return
        seen = e["cursor"]
        if e["type"] == "message.completed": print(e["data"]["text"])
        await client.ack("hello", seen)
        if e["type"] == "run.completed": await client.close()

    async def on_ready():
        await client.request("run.start", {"agent": "assistant", "session": "hello",
            "request_id": REQUEST_ID, "input": [{"type": "text", "text": "你好"}]})

    client = RosettaClient(os.environ["ROSETTA_URL"], os.environ["HELLO_PLUGIN_TOKEN"],
        "hello/0.1.0", on_event=on_event, on_ready=on_ready)
    await client.subscribe("hello", {"origin": "self",
        "types": ["message.completed", "run.completed"]})
    await client.run()

asyncio.run(main())
```

執行：

```bash
set -a; source .env; set +a
ROSETTA_URL=ws://127.0.0.1:8787/plugin/v1 uv run plugins/hello/hello.py
```

預期印出模型對「你好」的回覆，然後程式結束。這個 plugin 會自己觸發一個 run、訂閱自己的事件、處理完再 ack。

規則：

- **用 `cursor` 去重。** 已寫入資料庫的事件是至少送達一次，重連後可能重複。處理完再送 `events.ack`，代表這個位置以前都處理完了。
- **用 `hook_id` 去重。** `hook.call` 也是至少送達一次；同一個 `hook_id` 可能重送。保留已經做過的決定，重送時回覆同樣的結果。`hook.resolve` 的第一個決定有效，之後會回 `already_resolved`。
- `message.delta` 沒有 `cursor`，也不寫入資料庫，斷線不補送。需要完整內容時用 `message.completed`。
- 訂閱名稱一旦建立，`filter` 就固定了；要改 filter 必須先 `events.unsubscribe`，否則會回 `conflict`。
