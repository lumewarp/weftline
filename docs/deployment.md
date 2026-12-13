# 部署與維運

## 用 Docker 執行 core

建置 image：

```bash
docker build -t rosetta .
```

Container 內的 `listen` 和 `database` 要改。先複製一份：

```bash
cp -r examples/config container-config
```

再把 `container-config/rosetta.yaml` 的 server 區段改成：

```yaml
server:
  listen: 0.0.0.0:8787
  database: /data/rosetta.sqlite
```

`127.0.0.1` 在 container 裡只聽得到 container 自己，所以要用 `0.0.0.0`。`/data` 是 image 宣告的 volume，也是 uid 10001 可以寫入的位置；`/etc/rosetta` 是唯讀的設定掛載。保留 `prompts/` 的相對路徑，所以掛載整個 `container-config` 目錄。

執行：

```bash
docker run --rm -it \
  -p 127.0.0.1:8787:8787 \
  -v rosetta-data:/data \
  -v "$PWD/container-config:/etc/rosetta:ro" \
  --env-file .env \
  rosetta
```

Image 內的 `ROSETTA_CONFIG` 已設為 `/etc/rosetta/rosetta.yaml`。如果 endpoint 或 MCP server 在 host 的 loopback，Linux 上可以用 `--network host` 讓 container 直接連到 host；驗證這個 image 時就是用這個方式，因為測試用的 endpoint 和 demo tools 只聽 `127.0.0.1`。

檢查：

```bash
curl http://127.0.0.1:8787/healthz
# {"status":"ok"}
```

注意：

- **不要在沒有 TLS 的情況下直接對外開 port。** Plugin token 放在 `Authorization` header，LLM 金鑰在環境變數裡；core 本身沒有 TLS。把 8787 放在有 TLS 的 reverse proxy 後面。
- **一個資料庫只能有一個 core。** SQLite 只有一個 writer；k8s 上用 `replicas: 1`，更新策略用 `Recreate`，不要用 `RollingUpdate`，避免新舊 core 同時寫入。
- Named volume 會沿用 image 裡 `/data` 的擁有者（uid 10001）。如果改用 host 的 bind mount，目錄要讓 uid 10001 可寫。
- Container 內的使用者是 uid 10001，不是 root。

沙盒 container 的啟動方式見 [workspace.md](workspace.md#啟動)。

## 看 log

Core 把 log 寫到 stderr。一個 run 的每個步驟都帶同一個 run id，可以用它搜尋：

| 訊息 | 意思 |
|---|---|
| `run accepted` / `run started` | 已存檔、開始執行。兩者間隔就是排隊時間 |
| `model replied` | 模型回覆一次，含耗時、第一個字的時間、工具呼叫數，以及 token 數（endpoint 有回報才有） |
| `model request failed; retrying` | 模型請求失敗，會再試 |
| `calling tool` / `tool finished` | 工具執行的開始和結果 |
| `tool not run` | core 沒有執行這次呼叫，例如被擋下或工具不存在 |
| `run suspended until the plugin decides` / `hook decided` | 等待核准、有了決定 |
| `run completed` / `run failed` / `run cancelled` | 結束 |

Log 不會記錄對話內容、工具參數、工具結果和金鑰。例外是模型端點回的錯誤訊息，它會原樣出現在 `reason`。

要看更多細節，例如每次呼叫模型之前等了多久：

```bash
RUST_LOG=info,rosetta=debug,rmcp=off ./target/release/rosetta --config examples/config/rosetta.yaml
```

## Crash 後保留什麼

想自己試一次，見 [testing.md](testing.md#在回答中途-kill--9-core)。

| 情況 | 重啟後 |
|---|---|
| `run.start` 已被接受 | Run 存在資料庫；依原本順序接續。回覆前就已寫入，所以不會因為回覆遺失而重跑。 |
| LLM 回覆到一半中斷 | 重新詢問模型，使用新的 `message_id`；只收到 delta 的舊訊息不會完成。 |
| 工具已寫 `tool.started`，但沒有結果，`replay: unsafe` | 不重跑，結果標成 `unknown`；模型會被告知可能已經生效。 |
| 工具已寫 `tool.started`，但沒有結果，`replay: safe` | 用同一個 `call_id` 重跑；工具要用 `call_id` 去重。 |
| Hook 暫停中 | 決定存在資料庫；core 重啟不影響。超過 `expires_at` 就視為 `block`。 |
| 事件訂閱 | 從最後一次 ack 的下一筆繼續；至少送達一次，可能重複。 |
| `cancelling` 的 run | 完成取消。 |

`unsafe` 的工具呼叫最多執行一次：core 在送出 MCP 請求前先寫入紀錄，重啟後不會再送一次；如果 core 在工具執行前就掛掉，這次可能是零次。`safe` 則可能執行多次，所以工具本身必須用 `call_id` 去重。

`hook.call` 與事件都是至少送達一次（at-least-once），不是 exactly once。Plugin 要用 `hook_id` 和 `cursor` 去重；處理完再 ack。

不會保留的：

- `message.delta`。它不寫入資料庫，斷線不補送。
- Plugin 自己的記憶體狀態。範例 approval 用 `.rosetta-approval.json`，其他 plugin 要自己處理。
- MCP server 的記憶體狀態。Tool server 重啟後，它自己的資料要自己保存。

SIGKILL 測過；停電沒有測，不要把它當成保證。
