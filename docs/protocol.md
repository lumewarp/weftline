# Rosetta Plugin Protocol v1

> 狀態：實作中的規格。標示「保留」的部分在第一版不提供，使用時會回 `invalid`，不會默默改成別的行為。

Rosetta core 是通用的 agent runtime。它負責 agent loop、狀態、權限和事件紀錄，不認識 Discord、音樂或 Grafana。所有任務都由獨立 process 的 plugin 組合而成，plugin 可以用任何語言寫。

## 1. 四個接點

| 接點 | 方向 | 用途 | 協定 |
|---|---|---|---|
| Trigger | plugin → core | 開始或接續一次 run | 本協定 |
| Subscribe | core → plugin | 收到過程與結果 | 本協定 |
| Hook | core ⇄ plugin | 補資料、修改、擋下、暫停 | 本協定 |
| Tool | core → plugin | agent 能做的事 | **MCP，不另外發明** |

一個 plugin 可以使用任意幾個接點。只提供工具的 plugin 就是一般的 MCP server，完全不需要認識本協定。

## 2. 名詞

| 名詞 | 意義 |
|---|---|
| **Agent** | 一份設定：prompt、模型、可用工具、hook。例如 `discord-bot`、`incident` |
| **Session** | 一段連續對話，有自己的歷史，與其他 session 完全隔離。同一時間最多執行一個 run |
| **Run** | 從一次輸入到最終結果，中間可能有多輪 LLM 與工具呼叫 |
| **Context** | 附在 run 上的可信資料，例如誰在說話。模型看不到，除非設定明確允許 |
| **Event** | 已寫入資料庫、不可修改的一筆紀錄 |

## 3. 連線

Plugin 主動連到 core，因此 plugin 不需要對外開 port：

```
GET /plugin/v1    (WebSocket)
Authorization: Bearer <plugin token>
```

訊息格式為 JSON-RPC 2.0，與 MCP 相同。下文的範例省略 `jsonrpc` 和 `id`。

每個 plugin 有自己的 token。**Plugin 的名稱由 token 決定，不接受自稱**，命名空間與權限都以這個名稱為準。

### 交握

Plugin 送出的第一個請求必須是 `initialize`：

```json
{
  "method": "initialize",
  "params": { "versions": [1], "hooks": ["tool.before"], "software": "approval/0.1.0" }
}
```

```json
{
  "result": {
    "version": 1,
    "plugin": "approval",
    "agents": [],
    "observe": ["incident"],
    "permissions": ["subscribe", "hook:tool.before"]
  }
}
```

Token 無效時，WebSocket 升級會直接以 HTTP `401` 失敗。沒有共同版本，或要求了未授權的 hook，core 會回錯誤並關閉連線。必須在連線後 10 秒內完成交握；不需要 hook 時可省略 `hooks`。

### 連線規則

- Core **依收到的順序**處理同一條連線的請求，所以先送的 `run.start` 一定排在前面。雙方仍可同時有多個等待回覆的請求。
- 同一個 token 可以有多條連線。同一個訂閱名稱或同一個 hook 時間點只屬於**最後登記的連線**，舊的那條會收到 `superseded` 通知，`params` 為 `{ "subscription": "…" }` 或 `{ "hook": "tool.before" }`。只有那一項被接手，連線本身仍可使用。這讓 plugin 更新時能平順交接。
- Core 送來的請求可能比 `initialize` 的回覆先到，事件也可能比 `run.start` 的回覆先到。Plugin 等待回覆時，仍要處理收到的其他訊息。
- 收到不認識的請求（有 `id`）時回 `-32601`，不認識的通知則忽略。
- Core 每 30 秒送一次 WebSocket ping。90 秒沒有任何回應的連線會被關閉。
- 設定裡有某個 hook，但連線時沒有登記，視為該 hook 的 plugin 離線。
- 不支援 JSON-RPC batch。

### 只想觸發一次的情況

Webhook 或 cron 不必維持連線，可以用同一個 token 呼叫 `POST /v1/runs`，內容與 `run.start` 的 `params` 相同。

## 4. Trigger

### `run.start`

```json
{
  "method": "run.start",
  "params": {
    "agent": "discord-bot",
    "session": "channel-42:user-7",
    "request_id": "message-9001",
    "input": [{ "type": "text", "text": "播一首輕鬆的歌" }],
    "context": { "user_id": "7", "voice_channel_id": "88" },
    "metadata": { "reply_message_id": "9002" },
    "when_busy": "queue"
  }
}
```

```json
{ "result": { "run_id": "run_01", "status": "queued", "duplicate": false } }
```

Core **寫入資料庫後才回覆**。收到回覆就代表這個 run 不會遺失。

| 欄位 | 規則 |
|---|---|
| `session` | Core 自動加上 plugin 名稱，實際為 `discord/channel-42:user-7`。省略則每次都是新 session |
| `request_id` | 必填，同一 plugin 內唯一。重送會回傳原本的 run，`duplicate` 為 `true`。相同 ID 但內容不同則回 `conflict` |
| `input` | 一律視為**不可信**內容。目前只支援 `text` |
| `context` | Core 自動加上命名空間，成為 `discord.user_id`。Plugin 寫不到別人的命名空間。值只能是字串、整數或布林值，不能是 `null`、小數或巢狀資料 |
| `metadata` | 原樣附在該 run 已寫入資料庫的事件上，只給發起的 plugin。`message.delta` 不含這個欄位，請用 `run_id` 對應。模型和其他 plugin 都看不到 |
| `when_busy` | `queue`：排隊（預設）。`reject`：回 `busy`。`steer`（插入進行中的 run）保留 |

檢查順序固定為：格式與權限 → `request_id` → `busy` → 排隊上限。所以已經接受過的請求，重送時一定得到原本的 run，不會因為現在很忙而被拒絕。比對內容時使用 plugin 原本送出的值。被拒絕的請求不會占用 `request_id`。

`POST /v1/runs` 的狀態碼：建立 `201`、重複 `200`、`invalid` `400`、`unauthorized` `401`、`forbidden` `403`、`not_found` `404`、`conflict` 與 `busy` `409`、`overloaded` `429`。

`context` 屬於 run，不屬於 session，因為同一個頻道可能有不同的人說話。

> **多人共用一個 session 時要注意**：A 說過的話會留在歷史裡，影響 B 的 run。`bind` 能保證身分正確，但擋不住這種影響。需要隔離時，請替每個人使用不同的 session。

### Session 隔離

Session 屬於建立它的 plugin，這是 core 保證的界線，沒有設定可以放寬：

- Plugin 只能接續、查詢、取消**自己的** session 和 run。碰到別人的一律回 `not_found`，不透露它是否存在。
- 同一個 plugin 的不同 session 之間，歷史和 context 也互不相通。
- 模型看不到其他 session，core 也不提供搜尋或合併 session 的方法。

需要混用時，由 plugin 決定怎麼做，core 看到的仍是各自獨立的 session：

| 做法 | 例子 |
|---|---|
| 同一個 plugin 處理多個來源 | 一個值班 plugin 同時接 alert 和 Discord 訊息，對同一個事件使用同一個 session |
| Plugin 把內容帶進新 session | Discord plugin 把報告文字放進 `input`，開始新的對話 |
| Plugin 自己保存共用資料 | 記憶 plugin 用 hook 補入資料，共用範圍由它的設定決定 |

### 其他方法

| 方法 | 用途 |
|---|---|
| `run.cancel { run_id }` | 取消，回覆目前狀態。已經結束的 run 不變 |
| `run.get { run_id }` | 查詢目前狀態與最終結果 |
| `session.reset { session }` | 之後的 run 不再看到先前的歷史。有尚未結束的 run 時回 `busy` |

`session` 一律填自己取的名稱，不含 plugin 前綴。`run.cancel` 回覆 `{ run_id, status }`；`session.reset` 回覆 `{}`。

取消排隊中或暫停中的 run 會立刻生效。取消執行中的 run 會先進入 `cancelling`：通知 LLM 和工具停止，等工具結束或寬限時間（預設 10 秒）到了才真正結束。在那之前不會開始同一個 session 的下一個 run，避免兩者同時操作同一份資料。

### 歷史

送給模型的歷史是同一個 session 最近 `history_runs` 個 run（預設 20），以整個 run 為單位。每個工具呼叫一定有對應的結果，包含被擋下、取消和不明的。單一工具結果的文字有長度上限，超過會截斷並註明。

模型設定了 `vision: true` 時，目前這個 run 裡工具回傳的圖片會附在該輪所有工具結果之後的一則 `user` 訊息送給模型（單次請求最多 10 張、合計 12 MiB，超過時保留最新的並註明）。先前 run 的圖片不會再載入或重送，只保留文字標記。

模型回報內容太長時，core 會把歷史減半再試，直到完全不帶歷史。仍然太長才以 `context_too_long` 失敗，所以過長的歷史不會讓 session 從此無法使用。

### 使用者輸入圖片與檔案（保留）

使用者訊息夾帶圖片或檔案預計以 `POST /v1/blobs` 上傳再引用，ID 只有上傳的 plugin 能用。Core 不會依照 plugin 給的網址去下載，避免被利用來存取內網。工具透過 MCP 回傳的圖片不受此限，見第 7 節。

## 5. Subscribe

```json
{
  "method": "events.subscribe",
  "params": {
    "name": "replies",
    "filter": { "origin": "self", "types": ["run.*", "message.*", "tool.*"] }
  }
}
```

Core 以通知送出事件：

```json
{
  "method": "event",
  "params": {
    "subscription": "replies",
    "cursor": 1042,
    "type": "message.completed",
    "time": "2026-12-12T04:00:00Z",
    "agent": "discord-bot",
    "session": "discord/channel-42:user-7",
    "run_id": "run_01",
    "metadata": { "reply_message_id": "9002" },
    "data": { "text": "已經幫你播放了。" }
  }
}
```

`filter` 可以用 `origin`（`self` 或 `any`）、`agents`、`types`。預設只收得到自己觸發的 run。要看別人的，必須在該 plugin 的設定用 `observe` 列出 agent。這只能**讀取事件**，不能接續對方的 session。

看別人的 run 時，事件**不含** `metadata`、context、由 `bind` 填入的參數，以及 hook 補入的內容（例如 `SOUL.md`）。看得到的是輸出訊息、模型給工具的參數和執行結果。自己的 run 在 `tool.started` 看到的是實際執行的參數，含 hook 的修改。

> **工具的執行結果會原樣給模型和觀察者。** 工具 server 收得到 `bind` 的值，如果它把值寫進結果，core 不會過濾。不要讓工具回傳不該公開的參數。工具回傳的圖片內容**不會**放進事件，訂閱與觀察者只會看到文字標記（例如 `[image image/png]` 或 `[image … omitted]`）。

### 送達保證

- 訂閱以 plugin 加 `name` 識別，建立時就存下起點，之後進度存在 core。重新訂閱時 `filter` 必須相同，否則回 `conflict`；要更改請先 `events.unsubscribe { name }`。
- Plugin 處理完後送 `events.ack { "name": "replies", "cursor": 1042 }`，代表**這個位置以前的全部處理完了**。較舊的 ack 會被忽略，超過**這條連線**已送出位置的回 `invalid`，所以重新連線後，要等收到該事件才能 ack。
- `events.subscribe` 回覆 `{ name, cursor }`，`cursor` 是目前的起點。`events.ack` 和 `events.unsubscribe` 回覆 `{}`。
- 重新連線後，從最後一次 ack 的下一筆繼續。**每個事件至少送達一次，可能重複**，plugin 要用 `cursor` 去重。
- 同一個 session 的事件保證依序送達。
- 新的訂閱預設從當下開始，可用 `"from": "earliest"` 從最早保留的事件讀起。

### 事件類型

| 類型 | 說明 |
|---|---|
| `run.queued` `run.started` | |
| `run.suspended` `run.resumed` | 因 hook 暫停與恢復 |
| `run.completed` `run.failed` `run.cancelled` | 終點，每個 run 恰有一個 |
| `message.delta` | 逐字輸出。**不寫入資料庫、沒有 `cursor`、斷線不補送**。補送完舊事件後才會開始送 |
| `message.completed` | 完整訊息。以此為準，覆蓋 `message_id` 相同的 delta。Core 重啟後會重新詢問模型，並使用新的 `message_id`；先前只收到 delta 的訊息不會再完成 |
| `tool.started` | 已寫入紀錄，即將執行 |
| `tool.completed` | `outcome` 為 `ok`、`error`、`blocked`、`cancelled` 或 `unknown` |

`unknown` 表示不知道有沒有成功（見第 7 節）。每個 `tool.started` 都會有一個 `tool.completed`，而且一定在終點事件之前：run 被取消或失敗時，還沒有結果的工具會以 `unknown` 結束。

各事件的 `data`：

| 類型 | 欄位 |
|---|---|
| `run.suspended` | `hook_id`、`expires_at` |
| `run.completed` | `text`：最後一則訊息，可能為 `null` |
| `run.failed` | `code`、`message` |
| `message.*` | `message_id`、`turn`、`text`（delta 只有新增的部分） |
| `tool.started` | `call_id`、`turn`、`tool`、`arguments` |
| `tool.completed` | `call_id`、`turn`、`tool`、`outcome`、`text`（僅文字標記，不含圖片內容） |

`run.failed` 的 `code`：`blocked_by_hook`、`max_turns`、`context_too_long`、`llm_error`、`internal`。終點事件之後，該 run 不會再有任何事件。

## 6. Hook

Hook 會讓 run 停下來等回應，所以只在這些時間點提供：

| 時間點 | 常見用途 |
|---|---|
| `run.before` | 補入長期記憶、檢查使用者額度 |
| `model.before`（保留） | 花費上限 |
| `tool.before` | 人工核准、參數檢查 |

不需要擋下流程的事情（統計、存記憶、通知）請用 Subscribe。

### 兩種模式

| 模式 | 可以做 | 執行順序 | 預設失敗處理 |
|---|---|---|---|
| `mutate` | 修改或補充內容 | 先，依設定順序 | `continue`：略過 |
| `gate` | 放行、擋下、暫停，**不能修改** | 後 | `block`：擋下 |

所有 gate 都在 mutate 之後執行。Core 在問第一個 gate 之前就把內容存檔凍結，之後不再改變，確保**核准的內容就是實際執行的內容**。多個 gate 依設定順序逐一詢問，遇到第一個 `block` 就停止。

在 `tool.before`，mutate 只能回傳 `{ "arguments": { … } }`，而且不能碰由 `bind` 填入的參數，否則視為 hook 失敗。

### 呼叫與回應

```json
{
  "method": "hook.call",
  "params": {
    "hook_id": "hook_77",
    "point": "tool.before",
    "mode": "gate",
    "agent": "incident",
    "run_id": "run_02",
    "session": "alertmanager/api-oom",
    "context": {},
    "timeout_ms": 5000,
    "data": {
      "tool": "k8s.restart_deployment",
      "arguments": { "name": "api" },
      "bound": { "requested_by": "alertmanager" }
    }
  }
}
```

`bound` 是這個工具由 core 填入的參數（見第 7 節），hook 看得到但改不了。授權某個 plugin 使用 `tool.before`，就代表允許它看到這些值。`context` 只包含該 plugin 獲准看到的欄位。`run.before` 的 `data` 為 `{ "input": […] }`，gate 另外會看到已補入的內容。

| 回應 | 模式 | 意義 |
|---|---|---|
| `{ "action": "continue" }` | 兩者 | 繼續 |
| `{ "action": "modify", "data": { } }` | `mutate` | 以新內容取代 |
| `{ "action": "block", "reason": "…" }` | `gate` | 擋下。在 `tool.before`，理由會告訴模型，run 繼續；在 `run.before`，run 以 `blocked_by_hook` 失敗 |
| `{ "action": "suspend", "expires_at": "…" }` | `gate` | 暫停，稍後再決定。`expires_at` 為 RFC 3339 時間 |

`timeout_ms` 只限制這次回應。回應 `suspend` 之後，期限改由 `expires_at` 決定。

### `run.before` 能補入什麼

每個使用者可以有自己的人設（例如 `SOUL.md`）或記憶，由 plugin 在 run 開始前補入：

```json
{
  "action": "modify",
  "data": {
    "instructions": [{ "name": "soul", "text": "說話簡短，叫我阿明。" }],
    "background": [{ "name": "memory", "text": "上週問過爵士樂歌單。" }]
  }
}
```

| 欄位 | 用途 |
|---|---|
| `instructions` | 語氣、習慣等指示。順位在 agent 的 `prompt` 之後 |
| `background` | 參考資料，不當成指示 |

- **只能增加文字。** 不能改 agent 的 `prompt`、模型、可用工具、`bind` 或任何限制。
- 模型不一定每次都遵守指示的順位，所以權限一律由 core 執行，不依賴 prompt。
- 補入的內容會寫入事件紀錄，重啟後沿用同一份。下一個 run 才會讀到新版本。
- 每個 hook 可補入的長度有上限，超過視為 hook 失敗。

### Hook 看得到哪些 context

預設只看得到自己命名空間的 context。需要別人的欄位時，在設定裡逐一列出，例如 `context: [discord.user_id]`。

### 暫停

回應 `suspend` 後，run 的狀態存進資料庫，不佔用連線或運算資源，core 或 plugin 重啟都不影響。之後由同一個 plugin 送出決定：

```json
{
  "method": "hook.resolve",
  "params": { "hook_id": "hook_77", "action": "continue", "by": "discord:7" }
}
```

- 成功時回覆 `{}`。
- 決定只能是 `continue` 或 `block`。第一個決定有效，之後的回 `already_resolved`。
- 超過 `expires_at` 視為 `block`，core 停機期間過期的也一樣。期限不能超過設定的 `max_suspend`（預設 24 小時），超過則視為 hook 失敗。
- `hook.resolve` 可以比 `suspend` 的回應先到，一樣有效。
- `by` 只做稽核紀錄。**核准者有沒有權限，由 plugin 負責檢查。**

### 重送與離線

- 每個 `hook.call` **至少送達一次**。Core 重啟或 plugin 重連後，會以相同的 `hook_id` 重送，plugin 必須用它去重。計算額度或送出核准按鈕時特別重要。
- Plugin 離線或中途斷線時，core 會等它重連並重送，直到 `timeout` 為止，才依 `on_failure` 處理。

## 7. Tool

工具一律走 MCP，由 core 依設定連線。Core 額外做這幾件事：

**只開放設定列出的工具。** 其餘的模型看不到。許多 LLM 不接受名稱裡的 `.`，所以模型看到的是 `music__play`，事件、hook 和設定一律用 `music.play`。

**依序執行。** 模型一次要求多個工具時，core 依順序逐一處理，前一個結束才開始下一個。

**由 core 填入敏感參數。** 設定 `bind` 後，該參數會從模型看到的 schema 移除，執行時才填入。模型若仍硬給，以 core 的值為準。`bind` 有三種寫法：

| 寫法 | 意義 |
|---|---|
| `user_id: discord.user_id` | 填入 context 的值。沒有值時呼叫直接失敗，不會改問模型 |
| `region: { value: "tw" }` | 填入固定值 |
| `workspace_id: { omit: true }` | 不填，也不讓模型看到 |

> **敏感參數一定要列在 `bind`**，即使這個 agent 用不到。沒有列出的參數，模型看得到也能任意填寫。除了 plugin 的 context，也可以填入 core 產生的 `core.session_id`、`core.run_id`，這個命名空間沒有 plugin 能寫入。

**核准後改了設定。** 參數和 `bind` 的值在詢問 gate 之前固定。如果等待期間設定改變，會讓實際送出的內容和核准的不同，這次呼叫就不執行，以 `error` 結束，由模型決定要不要重新呼叫並重新核准。

**中斷後的處理。** 執行前先寫入 `tool.started`。如果 core 在收到結果前中斷：

| `replay` | 重啟後 |
|---|---|
| `unsafe`（預設） | 不重跑，結果標為 `unknown`，並告訴模型「可能已經成功，先確認再決定要不要重試」 |
| `safe` | 重跑。只能用在唯讀或重複執行無害的工具。中斷前後的設定都是 `safe` 才會重跑 |

Server 自己宣稱的唯讀標記只供參考，以設定為準。

逾時或傳輸中途斷線也一樣，因為 core 無法得知工具有沒有執行。只有確定連線沒有建立時，才會回報 `error`。Core 標成 `unknown` 時，工具可能**還在執行**，需要嚴格防止重疊的工具要自己用 `call_id` 判斷。

**附帶識別資料。** 每次呼叫在 MCP `_meta` 帶上 `rosetta/run_id` 和 `rosetta/call_id`。重跑時 `call_id` 不變，工具可以用它去重。

**工具回傳圖片。** 模型的 `vision` 預設為 `false`，此時圖片一律換成 `[image <mime> omitted]`，不保存也不送給模型。設為 `true` 時，core 接受 PNG、JPEG、WebP，驗證 base64 與檔頭相符且單張不超過 5 MiB（單一結果同樣受單次請求最多 10 張、合計 12 MiB 的上限約束），與工具結果在同一個資料庫交易寫入。格式不符或超限的圖片會留下附帶原因的文字標記，不會讓呼叫或 run 失敗；單一結果超限時保留前面的圖片。Core 只檢查檔頭，不解開圖片：內容損壞的圖片可能被模型拒絕，這個 run 會以 `llm_error` 失敗，之後的 run 不受影響。事件與 log 永遠不含圖片內容。

## 8. 並行與限制

不同 session 的 run 同時進行，同一個 session 內依序進行。

Core 隔離的是 plugin 之間的**資料**，不是資源。排隊上限由所有 plugin 共用；連線數、訂閱數和暫停中的 run 沒有上限。有問題的 plugin 可能拖慢其他 plugin，所以只安裝你信任的 plugin。要限制個別使用者，請用 `per_context`。

| 限制 | 超過時 |
|---|---|
| 全域 LLM 並行數 | 等待。各 session 輪流取得名額，不會由一個 session 占滿。每次呼叫 LLM 才占用，執行工具時釋放 |
| Agent 保留名額 | 從全域名額中劃出，其他 agent 不能使用。總和不能超過全域名額。該 agent 先用保留的，再用共用的 |
| 每個工具 server 的並行數 | 等待 |
| 依 context 欄位計算的上限，例如每個 `discord.user_id` | 超過執行數就排隊，超過排隊數就回 `overloaded` |
| 排隊總長度 | 回 `overloaded`，不寫入資料庫 |

暫停中的 run 不占用執行名額，但仍占住它的 session。決定之後要重新取得名額，順位在新的 run 之前，且不受排隊上限限制。Core 只比對設定指定的 context 欄位，不知道它代表使用者。

```yaml
limits:
  llm:
    concurrency: 8
    reserve: { incident: 2 }
  queue: { max: 200 }
  per_context:
    - key: discord.user_id
      running: 2
      queued: 5
  tools:
    music: { concurrency: 4 }
```

## 9. 設定範例

```yaml
plugins:
  discord:
    token: ${DISCORD_PLUGIN_TOKEN}
    allow: [trigger, subscribe]
    agents: [discord-bot]
  approval:
    token: ${APPROVAL_PLUGIN_TOKEN}
    allow: [subscribe, "hook:tool.before"]
    agents: []
    observe: [incident]      # 可讀取別人觸發的 incident 事件
  alertmanager:
    token: ${ALERT_PLUGIN_TOKEN}
    allow: [trigger]
    agents: [incident]

models:
  main:
    base_url: ${LLM_BASE_URL}
    api_key: ${LLM_API_KEY}
    model: ${LLM_DEFAULT_MODEL}

tools:
  music:
    url: http://music:8000/mcp
    timeout: 60s
  k8s:
    url: http://k8s-tools:8000/mcp

agents:
  discord-bot:
    model: main
    prompt: prompts/discord.md
    max_turns: 20
    tools:
      music.search: { replay: safe }
      music.play:
        bind:
          user_id: discord.user_id
          voice_channel_id: discord.voice_channel_id

  incident:
    model: main
    prompt: prompts/incident.md
    max_turns: 50
    tools:
      k8s.get_pods: { replay: safe }
      k8s.restart_deployment: {}
    hooks:
      - plugin: approval
        point: tool.before
        mode: gate
        match: [k8s.restart_deployment]
        timeout: 5s
        on_failure: block
```

`${…}` 只會在字串值裡展開，缺少變數時拒絕啟動。Plugin、agent 和工具 server 的名稱只能用小寫英數、`_` 和 `-`，`core` 是保留字。

「Discord 使用者對應到音樂工具的哪個參數」只出現在這份設定裡。Core 和音樂 plugin 都不知道彼此。

## 10. 相容性

- 協定版本是整數，只有不相容的修改才加一。
- 新增欄位和事件類型不算不相容。雙方必須忽略不認識的欄位與事件。
- 例外：core 收到不認識的 hook `action`，一律當成該 hook 失敗，依 `on_failure` 處理。

### 錯誤格式

JSON-RPC 的 `code` 必須是整數，所以協定錯誤一律使用 `-32000`，名稱放在 `data.code`：

```json
{ "error": { "code": -32000, "message": "session is busy", "data": { "code": "busy" } } }
```

格式錯誤使用 JSON-RPC 標準代碼（`-32700`、`-32600`、`-32601`、`-32602`）。

| `data.code` | 意義 |
|---|---|
| `unauthorized` `forbidden` | token 無效；沒有該權限 |
| `unsupported_version` | 沒有共同版本 |
| `invalid` | 內容不合規則，或使用了保留的功能 |
| `not_found` | agent、run、session、hook 或訂閱不存在，或無權查看 |
| `conflict` | `request_id` 重複但內容不同；訂閱的 `filter` 不同 |
| `busy` | session 還有未結束的 run |
| `overloaded` | 排隊已滿，稍後再試 |
| `already_resolved` | hook 已有決定、已過期或 run 已取消 |
| `internal` | core 內部錯誤，可以重試 |

## 11. 用三個 plugin 檢驗

### Discord：互動式

1. 收到 @mention，先回一則「…」，再送 `run.start`，`metadata` 放那則回覆的 ID。
2. 收到 `message.delta` 就更新回覆，由 plugin 控制頻率以符合 Discord 限制。
3. 收到 `run.completed` 就以 `text` 寫入最終內容，然後 ack。

Plugin 中途重啟時，會補收到 `message.completed`，`metadata` 裡有要編輯哪一則，所以**不需要自己的資料庫**。若在發出「…」之後、`run.start` 之前中斷，會留下一則沒有下文的「…」。

### 排程：沒有使用者

1. 時間到就送 `POST /v1/runs`，`request_id` 為 `daily-report:2026-12-12`。重啟後重送也不會跑兩次。
2. 結果由另一個寄信 plugin 訂閱 `daily-report` agent 取得，需要在設定裡用 `observe` 授權。

沒有使用者，context 就是空的。誤用了需要 `discord.user_id` 的工具會直接失敗，符合預期。停機期間錯過的排程要不要補跑，由排程 plugin 決定。

### 人工核准：暫停 run

1. 模型要呼叫 `k8s.restart_deployment`，core 送出 `hook.call`。
2. Plugin 送出核准按鈕，回應 `suspend`，期限一小時。
3. 有人按下按鈕，plugin 檢查權限後送 `hook.resolve`。
4. Core 繼續執行，或把「被拒絕」告訴模型。

## 12. Run 狀態與中斷處理

| 狀態 | 占住 session | 占用 `per_context` 名額 |
|---|---|---|
| `queued` | | |
| `running` | ✓ | ✓ |
| `suspended` | ✓ | |
| `resuming` | ✓ | |
| `cancelling` | ✓ | ✓ |
| `completed` `failed` `cancelled` | | |

| 從 | 條件 | 到 | 事件 |
|---|---|---|---|
| — | 接受 `run.start` | `queued` | `run.queued` |
| `queued` | session 空閒且有名額 | `running` | `run.started` |
| `running` | gate 回 `suspend` | `suspended` | `run.suspended` |
| `suspended` | 收到決定或過期 | `resuming` | |
| `resuming` | 有名額 | `running` | `run.resumed` |
| `running` | 模型回覆且沒有工具呼叫 | `completed` | `run.completed` |
| `running` | `run.before` 被擋、超過 `max_turns`、LLM 無法恢復的錯誤 | `failed` | `run.failed` |
| `queued` `suspended` `resuming` | `run.cancel` | `cancelled` | `run.cancelled` |
| `running` | `run.cancel` | `cancelling` | |
| `cancelling` | 工具結束或寬限時間到 | `cancelled` | `run.cancelled` |

`max_turns` 是呼叫 LLM 的次數上限。到達上限的那次若仍要求工具，這些工具不會執行，各寫入一筆 `cancelled` 結果後，run 才失敗。

### 五個交易

每一項都必須在同一個資料庫交易完成，順序不能對調：

1. **接受 `run.start`**：`request_id`、run、`run.queued`，之後才回覆 plugin。
2. **`run.before`**：存下補入的內容再問 gate；全部通過後標記完成，重啟後不重跑。
3. **收到 LLM 回覆**：整則訊息、所有工具呼叫與固定的 `call_id`、`message.completed`，之後才處理任何工具。
4. **執行工具前**：先存下凍結的參數再問 gate；放行後寫入 `tool.started`，之後才送出 MCP 請求。
5. **收到工具結果**：結果與 `tool.completed`。

### 重啟

開始接受新工作之前，先處理未結束的 run：過期的 hook 視為 `block`；`running` 的取回 session 並從紀錄接續；已開始但沒有結果的工具依 `replay` 處理；`cancelling` 的直接完成取消；`queued` 的維持原本順序。

## 13. 不在 v1 範圍

- 即時語音、影像串流
- 以 plugin 替換 agent loop、LLM provider 或資料庫。這些在 core 內以 Rust trait 擴充
- 同時執行多個 core。v1 只有一個 core 寫入資料庫，k8s 上為單一 replica，更新時會短暫中斷並從紀錄接續
- 標示「保留」的功能：`steer`、`model.before`、使用者輸入圖片、檔案與 `/v1/blobs`
- 清除舊事件。v1 全部保留

## 14. 還沒決定

1. **Sub-agent。** 工具可用 `_meta` 的 `run_id` 再觸發一個 run。它會有自己的 session，看不到上層的歷史，需要的資料由工具放進 `input`。還缺上下層關係、深度限制，以及父 run 取消時的處理。父 run 等待時必須釋放名額，否則會卡死。
2. **事件保留多久？** 清除後，離線太久的 plugin 需要得到明確的錯誤，而不是默默漏掉。
3. **敏感資料。** 事件和 hook 可能含有機密。需不需要對特定 plugin 遮蔽欄位？
