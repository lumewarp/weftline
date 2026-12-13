# Rosetta

## 1. 這是什麼

Rosetta 是一個通用的 agent runtime。它負責 agent loop、狀態、權限與事件紀錄，不認識 Discord、音樂或 Grafana。任務由獨立 process 的 plugin 組合而成；工具走 MCP，模型由 OpenAI 相容的 API 提供。

```text
plugin ── WebSocket/JSON-RPC ──> core ── OpenAI 相容 API ──> LLM
                                   │
                                   └── MCP/HTTP ──> tool server
```

Core 只有一個資料庫（SQLite），事件先寫入資料庫才對外回覆。Plugin 可以用任何語言寫；只提供工具的 plugin 就是一般的 MCP server。協定細節見 [docs/protocol.md](docs/protocol.md)。

## 2. 狀態

這是第一版，協定版本 1。

可以用：

- 一個 core 搭配一個 SQLite 資料庫，重啟後接續未完成的 run。
- Plugin 協定的 trigger、subscribe 與 hook；hook 支援 `run.before` 和 `tool.before`。
- MCP 工具，包含工具白名單、`bind`、`replay` 與 timeout。
- Streaming LLM 回覆、tool calls、approval 暫停與恢復。
- 全域 LLM 並行數、排隊上限與 per-context 限制。
- `--check` 設定檢查、Docker image，以及 `cli`、`approval`、`demo tools`、`workspace`、`workspace-slim`、`skills` 與 `context` 七個範例 plugin。
- Workspace plugin：有 `/dev/kvm` 時，每個 session 一台 microVM，可以跑 shell、Python 與 git，並支援檔案進出與看圖。
- Workspace-slim plugin：沒有 `/dev/kvm` 時，每個 session 一個 Deno + Pyodide 的 Python 沙盒；檔案進出與看圖的用法相同，但不能跑 shell，套件固定在 image 裡。
- Skills 與 context plugin：唯讀的 skill 資料夾（目錄放在工具說明，變動免重啟），以及每個 run 開始前依 agent 與使用者補入 `SOUL.md` 與 `USER.md`。

不在這一版（協定第 13 節）：

- 即時語音、影像串流。
- 用 plugin 取代 agent loop、LLM provider 或資料庫。這些在 core 內以 Rust trait 擴充。
- 同時執行多個 core 寫同一個資料庫。v1 只有一個 core，k8s 上是 replica 1。
- 協定標示「保留」的功能：`steer`、`model.before`、使用者訊息直接夾帶圖片與 `/v1/blobs`。
- 清除舊事件與舊圖片。v1 全部保留。
- Workspace VM 的網路（見 [docs/sandbox.md](docs/sandbox.md)）。

## 3. 從零開始跑

需要：

- Rust 1.99 以上。
- `uv`。範例 plugin 用 PEP 723 宣告 Python 相依套件，不需要先建 virtualenv。
- 一個 OpenAI 相容的 endpoint，支援 streaming 與 tool calls。

這一節先在四個 terminal 跑：demo tools、core、approval、chat；如果要一起用 skills 與 SOUL，再多開兩個選用 terminal 跑 `skills` 與 `context`。建置、token 與環境變數先在同一個 terminal 做完。

### 3.1 建置

```bash
cargo build --release
```

完成後 binary 在 `target/release/rosetta`。

### 3.2 產生 token

```bash
openssl rand -hex 24
```

下面 `.env` 會直接呼叫三次，分別給 CLI、approval 與 context。Token 至少 16 個字元；plugin 的名稱由 token 決定，不是由 plugin 自稱。兩個 plugin 的 token 不能相同。

### 3.3 環境變數

在 repo 根目錄建立 `.env`：

```bash
cat > .env <<EOF
LLM_BASE_URL=https://your-endpoint/v1
LLM_API_KEY=sk-your-key
LLM_DEFAULT_MODEL=your-model
CLI_PLUGIN_TOKEN=$(openssl rand -hex 24)
APPROVAL_PLUGIN_TOKEN=$(openssl rand -hex 24)
CONTEXT_PLUGIN_TOKEN=$(openssl rand -hex 24)
EOF
set -a; source .env; set +a
```

如果已經有舊的 `.env`，要補上 `CONTEXT_PLUGIN_TOKEN`，否則 core 會因缺少環境變數而拒絕啟動：

```bash
echo "CONTEXT_PLUGIN_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

`LLM_BASE_URL` 要包含版本前綴，core 會在後面接 `/chat/completions`。如果 endpoint 不需要金鑰，`LLM_API_KEY` 仍要給一個非空字串，因為範例設定會展開這個變數；缺少變數時 core 會拒絕啟動。

所有 terminal 都要載入同一份 `.env`：

```bash
cd /path/to/rosetta-rs
set -a; source .env; set +a
```

如果 token 不一致，WebSocket 升級會回 `401`。`.env` 已在 `.gitignore` 裡，不要 commit。

Core 不會自己讀 `.env`。改了 `.env` 以後，要在跑 core 的 terminal 重新執行上面的 `source`，再重啟 core。只重啟會沿用舊值。

### 3.4 Terminal 1：demo tools

```bash
uv run plugins/demo_tools/demo_tools.py
```

預期看到：

```text
demo tools: http://127.0.0.1:8000/mcp
```

`lookup` 只讀記憶體裡的假資料；`deploy` 會改資料，而且每執行一次就在這個 terminal 印一行。

### 3.5 Terminal 2：core

先檢查設定；成功時沒有輸出，exit code 是 0：

```bash
./target/release/rosetta --check --config examples/config/rosetta.yaml
```

再啟動：

```bash
./target/release/rosetta --config examples/config/rosetta.yaml
```

預期看到：

```text
listening on http://127.0.0.1:8787
INFO rosetta::tools::client: connected to MCP tool server server=demo
```

範例設定也有 `workspace`、`workspace-slim`、`skills` 與 `context`，這四個在執行時都是選用的：

- 沒有啟動第 5 節的 workspace server、第 6 節的 workspace-slim server 或第 7 節的 skills server 時，core 還是會啟動，只是 log 各多一行 `MCP tool server unavailable; retrying server=...`；其他工具照常可用。
- 沒有啟動 `context` plugin 時，core 一樣會啟動，但每個 run 開始前會等 `run.before` hook 最多 5 秒逾時，接著在沒有 `SOUL.md` 與 `USER.md` 的情況下照常執行。

Core 會建立 `examples/config/rosetta.sqlite`。`database` 和 `prompt` 的相對路徑都以設定檔所在目錄為準。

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

### 3.6 Terminal 3：approval

```bash
uv run plugins/approval/approval.py
```

這個 terminal 平常沒有輸出，等到 `demo.deploy` 需要核准時才會顯示內容。它會把未完成的核准寫入目前目錄的 `.rosetta-approval.json`，重啟後還在。這個檔案已在 `.gitignore` 裡。

### 3.7 Terminal 4：chat

```bash
uv run plugins/cli/cli_chat.py --agent assistant --session default
```

預期看到 `>`。直接輸入文字就會開始一個 run。

Plugin 會自動重連，所以 approval、context 與 chat 比 core 晚啟動也可以。停止時在 chat 輸入 `/quit`，其他 terminal 按 Ctrl-C。Core 收到第一次 Ctrl-C 會開始關閉，並等執行中的 run 最多 10 秒；第二次 Ctrl-C 立刻離開。

### 3.8 Terminal 5（選用）：skills

```bash
uv run plugins/skills/skills.py
```

預期看到：

```text
skills: http://127.0.0.1:8002/mcp (1 skills)
```

### 3.9 Terminal 6（選用）：context

記得先載入 `.env`（需要 `CONTEXT_PLUGIN_TOKEN`）：

```bash
uv run plugins/context/context.py
```

預期看到：

```text
context: reading SOUL.md and USER.md from .../examples/config/context
```

## 4. 用真實 endpoint 手動測試

以下每一步都要用實際的 endpoint。若 endpoint 或 proxy 會 buffer，streaming 和 timeout 的表現會不一樣。

### 4.1 答案逐字出現

在 chat 輸入：

```text
你好，請用三句話介紹自己。
```

預期文字一段一段出現，最後 `>` 回來。

如果一次全部出現，先確認 endpoint 支援 SSE，且 proxy 沒有開啟 buffering。Core 收到 chunk 就送出 `message.delta`，chat 收到就印出來；不是等完整回覆才印。如果完全沒有回覆，先看 core 的 stderr，確認 `LLM_BASE_URL`、`LLM_DEFAULT_MODEL` 與金鑰。

### 4.2 一次 tool call：lookup

在 chat 輸入：

```text
lookup billing 的狀態
```

預期看到類似：

```text
[tool] demo.lookup {"service": "billing"}
[tool] demo.lookup ok: {"health": "slow", "replicas": 1, "service": "billing", "state": "degraded", "version": "v3.2.0"}
工具回報：{"health": "slow", "replicas": 1, "service": "billing", "state": "degraded", "version": "v3.2.0"}
```

demo tools 的 terminal 不會多出任何一行，因為 `lookup` 不印東西。

如果模型直接回答、沒有呼叫工具，可能是 endpoint 或模型不支援 tool calls，或模型選擇不用工具。看 core stderr 有沒有工具相關錯誤。如果工具不存在或連不上，core 會把錯誤交給模型；先確認 Terminal 1 還在跑，且 `tools.demo.url` 是 `http://127.0.0.1:8000/mcp`。

### 4.3 deploy：核准

在 chat 輸入：

```text
deploy web v9
```

預期 chat 顯示：

```text
[waiting for approval]
```

approval 的 terminal 顯示：

```text
===== approval needed =====
hook:      hook_...
agent:     assistant
tool:      demo.deploy
arguments: {"service": "web", "version": "v9"}
bound:     {}
expires:   ...
Approve? type y and Enter; anything else blocks.
```

輸入 `y` 再按 Enter。預期 chat 依序出現 `[resumed]`、`demo.deploy` 的 started 與 completed，最後是模型的回覆；demo tools 的 terminal 印出：

```text
deploy #1: service=web version=v9
```

如果 approval 一直沒有顯示，先確認 Terminal 3 有連上 core，且設定的 `allow` 包含 `hook:tool.before`。如果 deploy 在核准前就執行，檢查 hook 的 `mode` 是不是 `gate`，以及 `match` 是否包含 `demo.deploy`。

### 4.4 deploy：拒絕

再輸入一次：

```text
deploy web v9
```

等到 approval 顯示同一個問題，輸入 `n too risky` 再按 Enter。任何不是 `y` 的輸入都會擋下；`n` 後面的文字會當成理由。

預期 chat 顯示：

```text
[tool] demo.deploy blocked: too risky
```

demo tools 的 terminal 不會多出行，模型的最後回覆會說沒有執行。如果 deploy 仍然執行，表示這個 hook 沒有真的擋下工具；檢查 `mode: gate` 與 `match`。

### 4.5 在回答中途 kill -9 core

先送一個會產生長回覆的請求，例如：

```text
請分段寫出大約 200 字的說明。
```

在文字還在出現時，找 core 的 PID：

```bash
pgrep -af 'target/release/rosetta --config examples/config/rosetta.yaml'
```

然後：

```bash
kill -9 <PID>
```

Core 的 terminal 會結束。重新在 Terminal 2 啟動 core；chat 和 approval 會自己重連，不需要重啟。預期 chat 的 run 繼續，答案會以新的 message 重新開始；畫面上舊的半截內容不會消失，這是正常的，因為 `message.delta` 不寫入資料庫。

如果沒有繼續，先確認重啟的是同一個資料庫，而且只有一個 core。Core 啟動時會處理未完成的 run；看 core stderr 有沒有 recovery 相關錯誤。

### 4.6 在等待核准時 kill -9 core

送出 deploy，等到 approval 顯示核准問題，但先不要回答。用上面的 `pgrep` 找 PID，然後 `kill -9 <PID>`，再重新啟動 core。

Chat 和 approval 會自己重連；approval 可能保留原本的提示，也可能再顯示一次，回答一次就好。輸入 `y` 之後，預期 deploy 只執行一次：demo tools 只多一行，回覆裡的 `runs` 只增加 1。

如果執行兩次，先確認沒有兩個 core 指向同一個資料庫，並看 approval 是否對同一個 `hook_id` 送出兩次決定。Core 會至少送達一次 `hook.call`，approval 必須用 `hook_id` 去重。

### 4.7 回報問題

請附上：

- Core 的 stderr。
- Chat 與 approval 的 stderr。
- Demo tools 的 stdout 與 stderr。
- 你的 endpoint 或 proxy 的錯誤回應。
- `./target/release/rosetta --version` 的輸出。

送出前移除敏感資料：`.env` 內容、`Authorization` header、plugin token、API key、endpoint 網址、`.rosetta-approval.json` 裡面的工具參數，以及任何你不想公開的 prompt。Core 的設定錯誤訊息會把引號中的值換成 `***`，但不要只依賴這個行為。

## 5. Workspace：每個 session 一個 microVM

有 `/dev/kvm` 時用這個；沒有 `/dev/kvm` 時用第 6 節的 `workspace-slim`。

`plugins/workspace` 是一個 MCP tool server，提供 `workspace.run` 與 `workspace.view`；開啟檔案功能後另外提供 `workspace.import` 與 `workspace.export`。Agent 用它在隔離的 Linux microVM 裡執行 shell 指令、存取檔案與檢視圖片。每個 session 一台 VM，`/work` 在呼叫之間保留；VM 沒有網路，也讀不到 server 的環境變數和檔案，或別的 VM 的檔案。

範例設定已經把這四個工具給 `assistant`，`session_id` 由 core 填入，模型不能改。`assistant-slim` 用第 6 節的 `workspace-slim`，不會同時拿到這兩組工具。沒有啟動 workspace 時，core 仍會啟動，只是這些工具不能用；其他功能照常。若模型支援看圖，把 `examples/config/rosetta.yaml` 裡 `models.main` 的 `vision: true` 取消註解即可。

### 5.1 需要什麼

- Linux 主機。`/dev/kvm` 必須存在，而且 container 可以讀寫。
- Docker。建置時需要網路下載 Python 套件；啟動後不需要 registry。
- 給 container 約 5 GiB 記憶體和 4 CPU。每台 VM 預設 1 GiB 記憶體、1 CPU、2 GiB 磁碟。

`/dev/kvm` 的群組通常是 `kvm`。下面的指令用 `--group-add "$(stat -c %g /dev/kvm)"` 把群組帶進 container，不需要把使用者加入 `kvm`。VPS 或雲端主機要有巢狀虛擬化；沒有 `/dev/kvm` 時，server 會印出原因並結束。

### 5.2 建置

```bash
./plugins/workspace/build.sh
```

這會建 guest image 和 server image。guest 是 VM 裡的 Linux，server image 把 guest image 包在裡面，所以啟動時不需要連 registry。guest image 的 tag 由內容決定；`/msb` 裡沒有這個 tag 時，第一次啟動會載入，約 9 秒。

預設 image 名稱是 `rosetta-workspace`。

### 5.3 啟動

```bash
docker run -d --rm --name rosetta-workspace \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
  -v rosetta-workspace-msb:/msb \
  -p 127.0.0.1:8001:8001 \
  rosetta-workspace
```

`--read-only`、`--cap-drop ALL` 和 `no-new-privileges` 是刻意收緊。除了 `/dev/kvm`，只有 `/msb` 是持久掛載；`/tmp` 與 `/run` 是 microsandbox 的暫存空間。`/msb` 保存 VM 和 `/work`，所以同一個 volume 在 container 重啟後還在；不要刪掉它，除非要清空全部。一個 volume 只能給一個 workspace container 用。

停止時用 `docker stop rosetta-workspace`，server 會先把開著的 VM 好好關掉。`docker kill` 或 `docker rm -f` 會直接中斷 VM，最後幾秒寫的檔案可能遺失。

看啟動 log：

```bash
docker logs rosetta-workspace
```

預期有 `workspace server: http://0.0.0.0:8001/mcp`。`/dev/kvm` 不可用時會顯示 `workspace startup error: ...` 並結束。

### 5.4 Token 與開啟檔案功能

Server 信任每個請求裡的 `session_id`：誰能連到這個 port，就能用任何 session 的 VM。範例只綁 `127.0.0.1`，不要直接對外開放。

要保護 MCP 端點（例如跨主機使用）時，設定 `WORKSPACE_TOKEN`。Server 從環境變數讀；core 從 `tools.workspace.token` 讀。範例設定是 `${WORKSPACE_TOKEN:-}`，所以兩邊共用同一個環境變數：

```bash
echo "WORKSPACE_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

要開啟檔案上傳、下載與 `workspace.import` / `workspace.export`，另外設定第二把不同的密鑰 `WORKSPACE_FILES_TOKEN`：

```bash
echo "WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

兩把 token 不能相同，否則 server 會拒絕啟動。`WORKSPACE_FILES_TOKEN` 只能用來存取 `/files`，不能跑指令；`WORKSPACE_TOKEN` 也不能存取 `/files`。沒有設定 `WORKSPACE_FILES_TOKEN` 時，`/files` 與 `import` / `export` 都不會開啟，但 `run` 與 `view` 照常可用。

在 5.3 的 `docker run` 指令加上 `-e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN`，再重啟 container 和 core。Token 只是一個 bearer header，沒有 TLS；跨主機時要放在 TLS proxy 後面。

#### 用 CLI 上傳與下載檔案

CLI 會讀取 `WORKSPACE_FILES_TOKEN` 與 `WORKSPACE_URL`（預設 `http://127.0.0.1:8001`）。載入 `.env` 後啟動 chat，就能用兩個指令：

- `/upload <檔案>`：把本機檔案上傳到暫存區，並附在下一則訊息送給模型（模型會看到 `Attached file: file_… (名稱, 大小)`，再自行呼叫 `workspace.import`）。
- `/download <ID> [存檔位置]`：下載檔案；省略存檔位置時存到目前資料夾，不會覆蓋既有檔案。當模型呼叫 `workspace.export` 時，CLI 也會直接印出對應的 `/download` 指令。

#### 用 `curl` 存取暫存區

其他程式可以直接呼叫同一個 server 的 HTTP 介面：

```bash
# 上傳（回傳 JSON：{ "id", "name", "size", "expires_at" }）
curl --fail-with-body "http://127.0.0.1:8001/files?name=cpu.csv" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN" \
  --data-binary @cpu.csv

# 下載
curl --fail -o cpu.csv "http://127.0.0.1:8001/files/<FILE_ID>" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN"
```

### 5.5 VM 的生命週期

| 事件 | 行為 |
|---|---|
| 第一次呼叫 | 建立 VM，約 0.8–0.9 秒；回覆會註明這是新的 VM |
| 後續呼叫，VM 已停止 | 重新啟動，約 0.7–0.8 秒 |
| 後續呼叫，VM 還開著 | 約 0.05–0.06 秒 |
| 閒置 10 分鐘 | 停止 VM；`/work` 保留 |
| 7 天沒有使用 | 刪除 VM 和 `/work` 的檔案 |
| 同時超過 4 台 | 關掉最久沒用的閒置 VM；都在忙時，新的呼叫最多等 30 秒 |
| 指令逾時或被取消 | 先溫和停止，檔案保留；3 秒沒停才強制關，這時最後幾秒寫的檔案可能遺失，回覆會說明 |
| Container 重啟 | VM 留在 `/msb`，下次呼叫重新啟動，檔案還在 |

VM 裡的行程在 VM 停止時一起結束。背景行程可以活到 VM 停止，但指令結束就回覆，不會等它。

### 5.6 上限

| 項目 | 預設 | 說明 |
|---|---|---|
| 指令時間 | 60 秒，最多 300 秒 | 模型可以帶 `timeout_seconds`；範例的 core timeout 是 330 秒 |
| VM 記憶體 | 1 GiB | 超過時 VM 裡的程式被終止 |
| VM CPU | 1 | 只占 1 個 vCPU |
| VM 磁碟 | 2 GiB | 寫入失敗 |
| stdout / stderr | 32 KiB / 8 KiB | 截斷，指令繼續 |
| 輸出總量 | 50 MiB | 超過就停止 VM |
| 單檔上限 | 100 MiB | `WORKSPACE_FILES_MAX_BYTES`；超過回 413 |
| 暫存區總量 | 5 GiB | `WORKSPACE_FILES_TOTAL_BYTES`；滿了回 507，不提早刪舊檔 |
| 暫存檔案保留 | 7 天 | `WORKSPACE_FILES_EXPIRE_SECONDS`（604800 秒） |
| 上傳停頓逾時 | 30 秒 | `WORKSPACE_FILES_STALL_SECONDS`；無資料就中止（408） |
| `import` / `export` 期限 | 120 秒 | `WORKSPACE_FILE_TIMEOUT_SECONDS`；範例 core timeout 是 180 秒 |
| `view` 期限 | 30 秒 | `WORKSPACE_VIEW_TIMEOUT_SECONDS`；範例 core timeout 是 90 秒 |
| `view` 圖片上限 | 長邊 1568 px / 5 MiB | 超過 1 MiB PNG 時自動改用 JPEG |
| Container | 5 GiB 記憶體、4 CPU | 保護主機 |

VM 的數字可以用 `WORKSPACE_*` 環境變數調整；container 的記憶體和 CPU 是 docker 參數。

### 5.7 手動測試

先照第 3 節啟動 demo tools、core、approval 和 chat。Workspace 可以在 core 之前或之後啟動；core 會自己重連。

在 chat 輸入：

```text
用 Python 算 1 到 100 的平方和
```

預期模型呼叫 `workspace.run`，回覆包含 `338350`。第一次呼叫會建立 VM，多花的時間約 1 秒。

接著輸入：

```text
在 /work/hello.txt 寫入 hello from my vm，然後印出來
```

再輸入：

```text
讀取 /work/hello.txt
```

預期看到 `hello from my vm`。同一個 session 的下一次呼叫還在同一個 VM；VM 閒置關閉後再呼叫，檔案也還在。

開另一個 session：

```bash
uv run plugins/cli/cli_chat.py --agent assistant --session other
```

輸入 `讀取 /work/hello.txt`。預期 VM 回報檔案不存在，因為這是另一個 session、另一台 VM。第一次呼叫的回覆會標示 `new workspace VM started`。

### 5.8 測試

`test_workspace.py` 用真的 microVM 跑完整測試。它需要 KVM，約 2 分鐘：

```bash
docker run --rm --name rosetta-workspace-test \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 4g --memory-swap 4g --pids-limit 512 --cpus 4 \
  -v rosetta-workspace-test-msb:/msb \
  rosetta-workspace python -m unittest -v /app/test_workspace.py
```

測試會建立自己的 VM，正常結束後刪除。

`test_e2e.py` 用真的 core、假的 LLM 和真的 container 一起測，約 40 秒：

```bash
cargo build --release
uv run plugins/workspace/test_e2e.py
```

## 6. Workspace-slim：沒有 KVM 的 Python 沙盒

`plugins/workspace-slim` 是 `workspace` 的替代方案，給沒有 `/dev/kvm` 的主機用。它提供 `workspace-slim.run` 與 `workspace-slim.view`；開啟檔案功能後另外提供 `workspace-slim.import` 與 `workspace-slim.export`。每個 session 有自己的 `/work`，但執行的是 Python，不是 shell。邊界由三層疊起來：Deno 的權限、Linux 的 Landlock、seccomp。

先選哪一個：有 `/dev/kvm` 就用第 5 節的 `workspace`，因為它是 KVM microVM，邊界比共用 kernel 的行程沙盒強。沒有 `/dev/kvm` 時才用 `workspace-slim`。同一個 agent 只給一種 workspace；範例設定是 `assistant` 用 `workspace`、`assistant-slim` 用 `workspace-slim`。

範例設定已經把這四個工具給 `assistant-slim`，`session_id` 由 core 填入，模型不能改。沒有啟動 server 時，core 仍會啟動，只是這些工具不能用；其他功能照常。若模型支援看圖，把 `examples/config/rosetta.yaml` 裡 `models.main` 的 `vision: true` 取消註解即可。

### 6.1 需要什麼

- Linux 主機，kernel 5.13 或更新，而且有開 Landlock。Server 啟動時會實際試一次；Landlock 不可用時拒絕啟動，不會默默降級。
- 不需要 `/dev/kvm`。
- Docker。建置時需要網路下載 Pyodide 與套件；啟動後不需要 registry。
- 給 container 約 5 GiB 記憶體和 4 CPU。同時最多 4 個執行，每次執行的行程群組上限 1 GiB。

這裡只在 Landlock ABI 7 的 kernel 上測過。5.13 以上的舊 kernel 少了 TCP 限制等次要保護，seccomp 仍會擋連線；細節見 [docs/sandbox.md](docs/sandbox.md)。

### 6.2 建置

```bash
./plugins/workspace-slim/build.sh
```

預設 image 名稱是 `rosetta-workspace-slim`。建置會下載固定版本的 Pyodide 與套件，解開後預先編譯，放進 `/site`；image 約 547 MB。建置時需要網路。

### 6.3 啟動

```bash
docker run -d --rm --name rosetta-workspace-slim \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m \
  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
  -v rosetta-workspace-slim-data:/data \
  -e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN \
  -p 127.0.0.1:8003:8003 \
  rosetta-workspace-slim
```

`--read-only`、`--cap-drop ALL` 和 `no-new-privileges` 是刻意收緊。`/data` 是唯一的持久掛載，保存 session 的 `/work` 與上傳暫存檔；container 重啟後還在。`/tmp` 是暫存空間。一個 `/data` volume 只能給一個 server 用，啟動時會鎖住。

停止時用 `docker stop rosetta-workspace-slim`，server 會終止執行中的行程。`docker kill` 或 `docker rm -f` 會直接中斷，最後幾秒寫的檔案可能遺失。

看啟動 log：

```bash
docker logs rosetta-workspace-slim
```

預期有：

```text
workspace-slim server: http://0.0.0.0:8003/mcp data_dir=/data files=enabled
```

沒有設定 `WORKSPACE_FILES_TOKEN` 時，最後會是 `files=disabled`。Landlock 不可用時，server 會印出下面這行並以 exit code 1 結束：

```text
workspace-slim startup error: Jail self-check failed (exit=126): jail.py: Landlock is required but unavailable on this kernel (errno=1: Operation not permitted)
```

errno 的數字與文字會依原因不同；重點是 `Landlock is required but unavailable`。

### 6.4 Token 與檔案功能

Server 信任每個請求裡的 `session_id`：誰能連到這個 port，就能用任何 session 的 `/work`。範例只綁 `127.0.0.1`，不要直接對外開放。

要保護 MCP 端點時設定 `WORKSPACE_TOKEN`；要開啟檔案上傳、下載與 `workspace-slim.import` / `workspace-slim.export`，另外設定不同的 `WORKSPACE_FILES_TOKEN`。兩把 token 不能相同，否則 server 拒絕啟動。`WORKSPACE_FILES_TOKEN` 只能存取 `/files`，不能跑 Python；`WORKSPACE_TOKEN` 也不能存取 `/files`。

變數名稱和第 5 節的 `workspace` 相同。`.env` 已經有這兩個值時直接沿用，不要再加一次，否則原本的 workspace 會因為 token 不同而連不上。還沒有的話：

```bash
echo "WORKSPACE_TOKEN=$(openssl rand -hex 24)" >> .env
echo "WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

6.3 的指令已經帶 `-e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN`；設定好 `.env` 後重啟 container 和 core。Token 只是一個 bearer header，沒有 TLS；跨主機時要放在 TLS proxy 後面。

#### 用 CLI 上傳與下載檔案

CLI 讀取 `WORKSPACE_FILES_TOKEN` 與 `WORKSPACE_URL`（預設 `http://127.0.0.1:8001`）。要對 `workspace-slim` 上傳下載，把 `WORKSPACE_URL` 指到 8003：

```bash
export WORKSPACE_URL=http://127.0.0.1:8003
uv run plugins/cli/cli_chat.py --agent assistant-slim --session default
```

- `/upload <檔案>`：把本機檔案上傳到暫存區，並附在下一則訊息送給模型。模型會看到 `Attached file: file_… (名稱, 大小)`，再自行呼叫 `workspace-slim__import`。
- `/download <ID> [存檔位置]`：下載檔案；省略存檔位置時存到目前資料夾，不會覆蓋既有檔案。當模型呼叫 `workspace-slim__export` 時，CLI 也會印出對應的 `/download` 指令。

CLI 一次只連一個 workspace。`WORKSPACE_URL` 指到 8001 時，`/upload` 的檔案只能給 `workspace__import`；指到 8003 時只能給 `workspace-slim__import`。上傳到一個 server 的檔案 ID 不能在另一個 server 的 `import` 使用。要換，改 `WORKSPACE_URL` 後重啟 chat。

#### 用 `curl` 存取暫存區

```bash
# 上傳（回傳 JSON：{ "id", "name", "size", "expires_at" }）
curl --fail-with-body "http://127.0.0.1:8003/files?name=cpu.csv" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN" \
  --data-binary @cpu.csv

# 下載
curl --fail -o cpu.csv "http://127.0.0.1:8003/files/<FILE_ID>" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN"
```

### 6.5 生命週期與儲存

| 事件 | 行為 |
|---|---|
| 第一次呼叫 | 建立 session 資料夾，回覆會註明這是新的 workspace |
| 後續呼叫，同一個 session | 用同一個 `/work`；每次都是新的行程，Python 變數不留 |
| 同一個 session 有重疊呼叫 | 新的呼叫先終止舊的，因為 core 已經放棄舊的 |
| 同時超過 4 個執行 | 排隊最多 30 秒；等不到就回報忙碌 |
| 執行逾時、超過記憶體/磁碟/輸出上限 | 終止整個 process group；`/work` 的檔案保留 |
| 閒置 7 天 | 刪除 session 的 `/work` |
| Container 重啟 | `/data` volume 裡的 `/work` 還在 |
| `docker stop` | 終止執行中的行程；檔案保留 |

Session 資料在 `/data/sessions/<sha256(session_id)>/work`，上傳暫存檔在 `/data/files`。`/data` 只能給一個 server 用。

### 6.6 上限

| 項目 | 預設 | 環境變數與說明 |
|---|---|---|
| 執行時間 | 60 秒，最多 300 秒 | `WORKSPACE_DEFAULT_TIMEOUT_SECONDS`、`WORKSPACE_MAX_TIMEOUT_SECONDS`；模型可以帶 `timeout_seconds` |
| Python 記憶體 | 768 MiB | `WORKSPACE_PYTHON_MEMORY_MIB`；超過時 Python 得到 `MemoryError` |
| 行程記憶體 | 1 GiB | `WORKSPACE_PROCESS_MEMORY_MIB`；超過時終止整個 process group |
| 同時執行 | 4 個 | `WORKSPACE_MAX_PROCESSES`；排隊最多等 30 秒（`WORKSPACE_SLOT_WAIT_SECONDS`） |
| `/work` 大小 | 1 GiB | `WORKSPACE_SESSION_MAX_BYTES`；超過時終止，檔案保留。之後只能刪檔，直到低於上限 |
| `/work` 檔案數 | 10,000 | `WORKSPACE_SESSION_MAX_FILES`；超過時終止，檔案保留 |
| stdout | 32 KiB | `WORKSPACE_STDOUT_CAP_BYTES`；截斷，程式繼續 |
| stderr | 8 KiB | `WORKSPACE_STDERR_CAP_BYTES`；截斷，程式繼續 |
| 輸出總量 | 50 MiB | `WORKSPACE_TOTAL_OUTPUT_CAP_BYTES`；超過時終止 |
| 執行緒 | 64 個 | 固定值；超過時終止 |
| 沙盒內單檔 | 256 MiB | 固定值；寫到超過時這次執行會中止並回報原因 |
| `import` / `export` 期限 | 120 秒 | `WORKSPACE_FILE_TIMEOUT_SECONDS`；範例 core timeout 是 180 秒 |
| `view` 期限 | 60 秒 | `WORKSPACE_VIEW_TIMEOUT_SECONDS`；範例 core timeout 是 120 秒 |
| 暫存區單檔 | 100 MiB | `WORKSPACE_FILES_MAX_BYTES`；超過回 413 |
| 暫存區總量 | 5 GiB | `WORKSPACE_FILES_TOTAL_BYTES`；滿了回 507 |
| 暫存檔保留 | 7 天 | `WORKSPACE_FILES_EXPIRE_SECONDS` |
| 上傳停頓 | 30 秒 | `WORKSPACE_FILES_STALL_SECONDS`；無資料就中止（408） |
| `view` 圖片 | 長邊 1568 px / 5 MiB | 在沙盒裡縮圖並重編為 PNG 或 JPEG |
| 沒有使用 | 7 天 | `WORKSPACE_EXPIRE_SECONDS`；刪除 `/work` |
| Container | 5 GiB 記憶體、4 CPU | 保護主機 |

範例的 `workspace-slim.run` core timeout 是 330 秒（300 秒執行加上 30 秒排隊）；`view` 是 120 秒（60 秒加上 30 秒排隊，再加一點餘裕）。

### 6.7 手動測試

先照第 3 節啟動 demo tools、core、approval 和 chat。`workspace-slim` 可以在 core 之前或之後啟動；core 會自己重連。記得載入 `.env`，並設好 `WORKSPACE_TOKEN`、`WORKSPACE_FILES_TOKEN` 與 `WORKSPACE_URL`。

在 chat 輸入：

```text
用 Python 算 1 到 100 的平方和
```

預期模型呼叫 `workspace-slim__run`，回覆包含 `338350`。第一次呼叫會建立 session，回覆多一行 `note: new workspace started`。

接著輸入：

```text
在 /work/hello.txt 寫入 hello from slim，然後印出來
```

再輸入：

```text
讀取 /work/hello.txt
```

預期看到 `hello from slim`。同一個 session 的下一次呼叫還在同一個 `/work`；每次呼叫都是新的行程，所以 Python 變數不會留。

開另一個 session：

```bash
uv run plugins/cli/cli_chat.py --agent assistant-slim --session other
```

輸入 `讀取 /work/hello.txt`。預期回報檔案不存在，因為這是另一個 session、另一個 `/work`。

重啟 container：

```bash
docker restart rosetta-workspace-slim
```

等 log 再次出現 `workspace-slim server:`，回到原本的 session 讀 `/work/hello.txt`，預期檔案還在。

測試檔案流程：

```text
/upload /tmp/cpu.csv
用 cpu-report 畫圖並給我 PNG
```

預期模型呼叫 `workspace-slim__import`、`workspace-slim__run`、`workspace-slim__view` 與 `workspace-slim__export`；chat 會印出 `/download <ID>`。執行 `/download <ID> /tmp/cpu.png`，預期得到一個 PNG。

測試逾時：

```text
用 timeout_seconds=5 執行 while True: pass
```

預期回覆 `error: Execution timed out after 5s. Existing files in /work were kept.`，其他 session 不受影響。

### 6.8 測試

`test_runtime.py`、`test_sandbox.py` 與 `test_server.py` 在 image 裡跑。它們需要可寫的 `/data`；下面用一個 named volume：

```bash
for test in test_runtime test_sandbox test_server; do
  docker run --rm \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp:rw,size=256m \
    --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
    -v rosetta-workspace-slim-test-data:/data \
    rosetta-workspace-slim python -m unittest -v /app/$test.py
done
docker volume rm rosetta-workspace-slim-test-data
```

`test_runtime.py` 檢查隔離與 Landlock/seccomp；`test_sandbox.py` 用假的 runner 檢查上限、取消、搶占與檔案；`test_server.py` 用真的 MCP client 檢查工具、token、檔案流程、重啟與平行 session。

`test_e2e.py` 用真的 core、假的 LLM 和真的 container 一起測：

```bash
cargo build --release
uv run plugins/workspace-slim/test_e2e.py
```

範例設定由 `cargo test -p rosetta --test config` 檢查。KVM 版本的測試與 microVM 生命週期見 5.8。

## 7. Skills 與 SOUL

這兩個 plugin 分開處理兩種資料：

- **`plugins/skills`**（MCP tool server）：一個唯讀的 skill 資料夾，提供 `skills.view` 工具。所有 skill 的名稱與簡介直接放在工具說明裡，模型在需要時再讀全文與附檔。
- **`plugins/context`**（Rosetta `run.before` mutate hook）：每個 run 開始前從磁碟讀取 `SOUL.md`（語氣與行為準則）與該使用者的 `USER.md`（背景資訊），補進請求裡。

兩者都不寫入磁碟，也不讓模型修改內容。

### 7.1 Skills

預設目錄是 `examples/config/skills`，結構如下（採用 agentskills.io 格式）：

```text
examples/config/skills/
  cpu-report/
    SKILL.md
    scripts/
      plot_cpu.py
```

一份最小的 `SKILL.md`：

```markdown
---
name: cpu-report
description: Turn a CPU utilization CSV file into a time-series chart (PNG) and a short summary using workspace tools.
---

# CPU Report

1. Import the CSV into `/work` with `workspace__import`.
2. Inspect the columns, run the script, and export the PNG with `workspace__export`.
```

規則與行為：

- 只有 `SKILLS_DIR` 下第一層的資料夾會被當成 skill；以 `.` 開頭的項目與一般檔案會被忽略。
- `name` 只能用 `a-z`、`0-9` 和 `-`（1–64 字元，不可開頭、結尾或連續 `--`），而且必須與資料夾同名；`description` 必須是非空字串，最多 1024 字元。其他 YAML 欄位允許但會忽略。
- 缺少 `SKILL.md`、YAML 格式錯誤、名稱或簡介不合規、超過 60 KiB、非 UTF-8 或 symlink 指到目錄外的 skill 都會被跳過，不影響其他 skill；原因會印在 `skills.py` 的 stderr（同一原因只記一次）。
- Server 每 2 秒掃描一次資料夾；新增、修改或刪除 skill 會送出 MCP `notifications/tools/list_changed`，core 會自動更新工具說明，**不需要重啟 core 或 skills server**。呼叫 `skills.view` 時每次都直接從磁碟讀檔。以 `.` 開頭的檔案（例如 `.git`、`.env`）不會列出，也讀不到。
- `skills.view` 只回傳文字，不會自動把腳本送進 workspace VM；模型需要把腳本內容複製過去執行，所以附帶的腳本請保持精簡。
- 如果不同 agent 需要看到不同的 skill 清單，各自跑一個 `skills.py`（設不同的 `SKILLS_DIR` 與 `SKILLS_PORT`），在 `rosetta.yaml` 的 `tools` 分別掛成不同名稱的 MCP server，再讓每個 agent 的 `tools` 只列自己的那一個。工具名稱會跟著 server 名稱變，例如 `incident_skills.view` 在 prompt 裡要寫成 `incident_skills__view`。
- **安全提醒**：模型會把 skill 的內容當成可信的指示來照做，因此只放你看過且信任的 skill。

### 7.2 SOUL 與 USER

預設目錄是 `examples/config/context`，結構如下：

```text
examples/config/context/
  SOUL.md                          # 所有 agent 共用
  agents/<agent>/SOUL.md           # 若存在，取代上面的共用 SOUL.md
  users/<plugin>/<user_id>/USER.md # 依 plugin 與使用者分開存放
```

`examples/config/context/users/` 已加入 `.gitignore`，避免個人資料進入 git。

- **`SOUL.md` 放進 `instructions`**（接在 agent prompt 後面），用來定義語氣、風格與一般準則。
- **`USER.md` 放進 `background`**（標記為參考資料而非系統指示），因為未來可能由使用者自行維護，不能當成系統指令。
- 每個 run 都會重新讀檔，修改後從下一個 run 生效，不需要重啟。

使用者 ID 的傳遞路徑：

1. CLI 送出 `run.start` 時會帶 `context: { "user_id": "<使用者>" }`，預設是系統登入名稱，可用 `--user <名稱>` 指定。Core 會幫它加上 plugin 命名空間，成為 `cli.user_id`。
2. `rosetta.yaml` 的 `plugins.context.context` 列出允許 `context` plugin 讀取的欄位（例如 `[cli.user_id]`）。
3. `context.py` 的 `CONTEXT_USER_KEYS`（預設 `cli.user_id`）決定要查哪些欄位，對應到 `users/<plugin>/<user_id>/USER.md`。

之後接上 Discord 時，只要在 `rosetta.yaml` 把 `plugins.context.context` 改成 `[cli.user_id, discord.user_id]`，啟動 `context.py` 時加上：

```bash
CONTEXT_USER_KEYS=cli.user_id,discord.user_id uv run plugins/context/context.py
```

就會對應到 `users/discord/<user_id>/USER.md`。每個 plugin 只能列一個欄位，因為資料夾只用 plugin 名稱區分；列兩個會拒絕啟動，避免其中一個欄位的值對到別人的檔案。

`users/` 底下不接受 symlink 和 hard link，這樣以後讓使用者自己寫檔時，也讀不到別人的 `USER.md`。

預設設定下，`run.before` 的 `mutate` hook 若逾時或斷線（`on_failure` 預設 `continue`），run 會在 5 秒後照常進行。如果要**強制要求**一定要載入 `SOUL.md`（context plugin 沒開就擋下 run），在 `rosetta.yaml` 的該條 hook 加上 `on_failure: block`：

```yaml
    hooks:
      - plugin: context
        point: run.before
        mode: mutate
        timeout: 5s
        on_failure: block
```

### 7.3 上限與環境變數

- **Skill 檔案上限**：單檔 60 KiB（超過或非 UTF-8 直接回錯誤，不回傳一半的內容，避免腳本被截斷）。
- **Skill 目錄長度**：`skills.view` 的工具說明維持在 16,000 字元以內；超出時會平均縮短每個簡介，但保留所有 skill 名稱。Skill 多到連名稱都放不下時會超過這個長度，並在 log 提醒。
- **SOUL / USER 檔案上限**：單檔 12 KiB（超過會截斷、註明並記 log）；單次 hook 回覆總計最多 30 KiB（低於 core 的 32 KiB `max_added_bytes` 上限）。

| 環境變數 | 所屬 | 預設 | 說明 |
|---|---|---|---|
| `SKILLS_DIR` | `skills.py` | `examples/config/skills` | Skill 資料夾路徑 |
| `SKILLS_PORT` | `skills.py` | `8002` | 監聽 port（固定綁 `127.0.0.1`） |
| `CONTEXT_PLUGIN_TOKEN` | `context.py` | 必填 | 與 `rosetta.yaml` 中 `plugins.context.token` 一致 |
| `CONTEXT_DIR` | `context.py` | `examples/config/context` | `SOUL.md` 與 `users/` 的根目錄 |
| `CONTEXT_USER_KEYS` | `context.py` | `cli.user_id` | 逗號分隔的 `<plugin>.<key>` 清單，每個 plugin 最多一個 |
| `ROSETTA_URL` | `context.py` | `ws://127.0.0.1:8787/plugin/v1` | Core 的 WebSocket 端點 |

### 7.4 手動測試

照第 3 節啟動 demo tools、core、approval、skills、context 與 chat（加上 `--user alice` 方便測試）：

```bash
uv run plugins/cli/cli_chat.py --agent assistant --session default --user alice
```

1. **測試 SOUL**：在 chat 問一個開放問題（例如「請簡單打個招呼」），預期回覆簡短直接，符合 `examples/config/context/SOUL.md` 的語氣。
2. **測試 USER.md**：另開一個 terminal 建立 `alice` 的 `USER.md`：

```bash
mkdir -p examples/config/context/users/cli/alice
cat > examples/config/context/users/cli/alice/USER.md <<'EOF'
使用者是 Alice，偏好繁體中文與條列式回覆，常用 Python。
EOF
```

再在 chat 問「你知道我的偏好嗎？」，預期模型能回答出 `USER.md` 裡的內容。

3. **測試 skill 目錄**：在 chat 問「目前有哪些 skill 可以用？」，預期模型列出 `cpu-report`。
4. **測試熱更新（免重啟）**：在 core 與 skills 持續執行的狀態下新增一個 skill：

```bash
mkdir -p examples/config/skills/hello-demo
cat > examples/config/skills/hello-demo/SKILL.md <<'EOF'
---
name: hello-demo
description: Reply with a short greeting and mention the word rosetta-skill-ok.
---

When asked to test the hello-demo skill, include the exact token `rosetta-skill-ok`.
EOF
```

等約 2 秒後再問「現在有哪些 skill？請讀 hello-demo 並照做」，預期不用重啟任何程式就能看到 `hello-demo` 並呼叫 `skills__view`。測完後可刪除 `examples/config/skills/hello-demo`。

## 8. 寫自己的 plugin

Plugin 協定在 [docs/protocol.md](docs/protocol.md)。Python 的 client 在 [plugins/client](plugins/client)，它處理 WebSocket、JSON-RPC id、重連、事件與 hook 呼叫。每個 plugin 各有一個資料夾，在檔案開頭用 `[tool.uv.sources]` 引用這個 client。如果 plugin 不在這個 repo，把 `rosetta_plugin.py` 複製到旁邊也可以。

先在設定的 `plugins` 加上：

```yaml
plugins:
  # 加在既有的 cli、approval、context 旁邊，縮排對齊
  hello:
    token: ${HELLO_PLUGIN_TOKEN}
    allow: [trigger, subscribe]
    agents: [assistant]
```

在 `.env` 加上 `HELLO_PLUGIN_TOKEN=$(openssl rand -hex 24)`，重新載入並重啟 core。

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

## 9. 設定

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

### server

| 鍵 | 預設 | 說明 |
|---|---|---|
| `server.listen` | `127.0.0.1:8787` | `host:port`；port 0 會選一個空閒的 port |
| `server.database` | `rosetta.sqlite` | SQLite 路徑；相對於設定檔目錄 |
| `server.cancel_grace` | `10s` | 取消時等工具結束的寬限時間 |
| `server.max_suspend` | `24h` | `expires_at` 的上限 |
| `server.max_message_bytes` | `1048576` | 單一 plugin 訊息的上限（1 MiB） |

### models.\<name\>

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

### plugins.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `token` | 必填 | 至少 16 個字元，且在 plugin 之間唯一 |
| `allow` | `[]` | `trigger`、`subscribe`、`hook:run.before`、`hook:tool.before` |
| `agents` | `[]` | 這個 plugin 可以觸發的 agent |
| `observe` | `[]` | 這個 plugin 可以用 `origin: any` 讀取哪些 agent 的 run |
| `context` | `[]` | 這個 plugin 的 hook 可以看哪些其他命名空間的 context key |

### tools.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `url` | 必填 | MCP endpoint，http 或 https |
| `token` | 無 | 送給 MCP server 的 bearer token |
| `timeout` | `60s` | 每次工具呼叫的預設 timeout |

### agents.\<name\>

| 鍵 | 預設 | 說明 |
|---|---|---|
| `model` | 必填 | 必須是 `models` 裡的名字 |
| `prompt` | 必填 | prompt 檔路徑；相對於設定檔目錄。模型看到的工具名稱是 `server__tool`（例如 `workspace__run`），prompt 裡要用這個寫法 |
| `max_turns` | `20` | 一個 run 最多呼叫幾次 LLM |
| `history_runs` | `20` | 送給模型的歷史 run 數；`0` 表示不帶歷史 |
| `max_tool_result_bytes` | `65536` | 單一工具結果給模型的長度上限（64 KiB） |
| `tools` | `{}` | 這個 agent 可以用的工具；格式見下表 |
| `hooks` | `[]` | 這個 agent 的 hook；格式見下表 |

### agents.\<name\>.tools.\<server.tool\>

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

### agents.\<name\>.hooks[]

| 鍵 | 預設 | 說明 |
|---|---|---|
| `plugin` | 必填 | 必須是設定的 plugin |
| `point` | 必填 | `run.before` 或 `tool.before` |
| `mode` | 必填 | `mutate` 或 `gate` |
| `match` | 無 | 只套用哪些工具；只有 `tool.before` 可以用，省略表示全部 |
| `timeout` | `5s` | 單次 hook 回應的期限 |
| `on_failure` | gate → `block`；mutate → `continue` | Hook 失敗或超時時怎麼辦 |
| `max_added_bytes` | `32768` | `run.before` 最多可以補入多少文字（32 KiB） |

### limits

| 鍵 | 預設 | 說明 |
|---|---|---|
| `llm.concurrency` | `8` | 同時進行的 LLM 呼叫數 |
| `llm.reserve` | `{}` | 每個 agent 保留的名額；總和不能超過 `llm.concurrency`，等於時每個 agent 都要有 reserve |
| `queue.max` | `200` | 所有 session 的排隊 run 上限 |
| `per_context` | `[]` | 依 context key 限制同時執行與排隊數 |
| `tools.\<server\>.concurrency` | 無 | 每個 MCP server 的同時呼叫上限；未設定表示不限制 |

`per_context` 的每一項需要 `key`、`running`、`queued`，三個都必填。`key` 必須是某個 plugin 的 context key。

## 10. Docker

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

## 11. Crash 後保留什麼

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

## 12. 開發

測試指令：

```bash
cargo test --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
uv run plugins/tests/test_plugins.py
uv run plugins/tests/test_knowledge_e2e.py
```

`crates/rosetta/Cargo.toml` 有 `test-hooks` feature，會加入 `libc` 和 `ROSETTA_TEST_CRASH_AT` 的 crash point。`tests/crash.rs` 用它在每個資料庫交易的前後中斷真正的 binary；沒有 `--all-features` 就不會跑這些測試。它只給開發與測試用；release build 不要開，Dockerfile 也用預設 features。正式版本不應該包含這個 feature。

## 文件

- [docs/protocol.md](docs/protocol.md)：plugin 協定 v1，包含 trigger、subscribe、hook、錯誤碼與中斷處理。
- [docs/sandbox.md](docs/sandbox.md)：microVM 與 workspace-slim 的做法、隔離邊界與限制。
- [examples/config](examples/config)：本文件使用的範例設定。
- [plugins](plugins)：Python client 與七個範例 plugin。
