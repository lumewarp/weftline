# 設定檔

範例見 [examples/config/rosetta.yaml](../examples/config/rosetta.yaml)。Plugin 自己的環境變數寫在各 plugin 的文件：[workspace](workspace.md#上限與環境變數)、[skills 與 context](skills-and-context.md#上限與環境變數)。

設定檔路徑的順序是：`--config`、`$ROSETTA_CONFIG`、目前目錄的 `rosetta.yaml`。

`database` 與 `prompt` 的相對路徑以設定檔所在目錄為準。`${NAME}` 與 `${NAME:-default}` 只會在字串值裡展開；缺少變數時拒絕啟動。不認識的欄位也會被拒絕，不會默默忽略。

檢查設定：

```bash
./target/release/rosetta --check --config examples/config/rosetta.yaml
echo $?
```

成功時沒有輸出，exit code 是 `0`。失敗時逐條印出 `路徑: 訊息`，exit code 是 `2`，例如：

```text
models.main.base_url: environment variable LLM_BASE_URL is not set
plugins.cli.token: must be at least 16 characters
```

所有名稱（model、plugin、tool server、agent）只能用小寫英數、`_` 和 `-`。Plugin 的名稱 `core` 是保留字。Plugin token 至少 16 個字元，且每個 plugin 都不同。

## server

| 鍵 | 預設 | 說明 |
|---|---|---|
| `server.listen` | `127.0.0.1:8787` | `host:port`；port 0 會選一個空閒的 port |
| `server.database` | `rosetta.sqlite` | SQLite 路徑；相對於設定檔目錄 |
| `server.cancel_grace` | `10s` | 取消時等工具結束的寬限時間 |
| `server.max_suspend` | `24h` | `expires_at` 的上限 |
| `server.max_message_bytes` | `1048576` | 單一 plugin 訊息的上限（1 MiB） |

## models.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `base_url` | 必填 | 例如 `https://host/v1`；core 會接 `/chat/completions` |
| `api_key` | 無 | 有設定就送 `Authorization: Bearer` |
| `model` | 必填 | 送給 endpoint 的模型名稱 |
| `echo_reasoning` | `false` | 同一個 run 的下一輪是否帶回 `reasoning_content` |
| `vision` | `false` | 是否把工具回傳的圖片交給模型；模型不支援看圖時維持 `false` |
| `idle_timeout` | `120s` | 兩個 stream chunk 之間的最長等待 |
| `total_timeout` | `15m` | 一次 LLM 呼叫的總期限，含重試 |
| `max_retries` | `3` | 第一次之外的嘗試次數；`0` 表示不重試 |

## plugins.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `token` | 必填 | 至少 16 個字元，且在 plugin 之間唯一 |
| `allow` | `[]` | `trigger`、`subscribe`、`hook:run.before`、`hook:tool.before` |
| `agents` | `[]` | 這個 plugin 可以觸發的 agent |
| `observe` | `[]` | 這個 plugin 可以用 `origin: any` 讀取哪些 agent 的 run |
| `context` | `[]` | 這個 plugin 的 hook 可以看哪些其他命名空間的 context key |

## tools.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `url` | 必填 | MCP endpoint，http 或 https |
| `token` | 無 | 送給 MCP server 的 bearer token |
| `timeout` | `60s` | 每次工具呼叫的預設 timeout |

## agents.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `model` | 必填 | 必須是 `models` 裡的名字 |
| `prompt` | 必填 | prompt 檔路徑；相對於設定檔目錄。模型看到的工具名稱是 `server__tool`（例如 `workspace__run`），prompt 裡要用這個寫法 |
| `max_turns` | `20` | 一個 run 最多呼叫幾次 LLM |
| `history_runs` | `20` | 送給模型的歷史 run 數；`0` 表示不帶歷史 |
| `max_tool_result_bytes` | `65536` | 單一工具結果給模型的長度上限（64 KiB） |
| `tools` | `{}` | 這個 agent 可以用的工具；格式見下表 |
| `hooks` | `[]` | 這個 agent 的 hook；格式見下表 |

## agents.\<name\>.tools.\<server.tool\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `replay` | `unsafe` | `safe`：中斷後可重跑；`unsafe`：標成 `unknown`，不重跑 |
| `bind` | `{}` | 由 core 填入的參數；三種寫法見下 |
| `timeout` | 無 | 覆蓋 `tools.<server>.timeout` |

`bind` 的寫法：

```yaml
bind:
  user_id: discord.user_id          # 從 context 取值；沒有值時呼叫失敗
  region: { value: tw }             # 固定值
  workspace_id: { omit: true }      # 不填，也不讓模型看到
```

有 `bind` 的參數會從模型看到的 schema 移除。敏感參數一定要列在 `bind`，即使這個 agent 目前用不到。`core.session_id` 和 `core.run_id` 是 core 提供的唯二 `core` 命名空間值。

## agents.\<name\>.hooks[]

| 鍵 | 預設 | 說明 |
|---|---|---|
| `plugin` | 必填 | 必須是設定的 plugin |
| `point` | 必填 | `run.before` 或 `tool.before` |
| `mode` | 必填 | `mutate` 或 `gate` |
| `match` | 無 | 只套用哪些工具；只有 `tool.before` 可以用，省略表示全部 |
| `timeout` | `5s` | 單次 hook 回應的期限 |
| `on_failure` | gate → `block`；mutate → `continue` | Hook 失敗或超時時怎麼辦 |
| `max_added_bytes` | `32768` | `run.before` 最多可以補入多少文字（32 KiB） |

## limits

| 鍵 | 預設 | 說明 |
|---|---|---|
| `llm.concurrency` | `8` | 同時進行的 LLM 呼叫數 |
| `llm.reserve` | `{}` | 每個 agent 保留的名額；總和不能超過 `llm.concurrency`，等於時每個 agent 都要有 reserve |
| `queue.max` | `200` | 所有 session 的排隊 run 上限 |
| `per_context` | `[]` | 依 context key 限制同時執行與排隊數 |
| `tools.<server>.concurrency` | 無 | 每個 MCP server 的同時呼叫上限；未設定表示不限制 |

`per_context` 的每一項需要 `key`、`running`、`queued`，三個都必填。`key` 必須是某個 plugin 的 context key。
