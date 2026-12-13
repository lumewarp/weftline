# Rosetta

Rosetta 是一個通用的 agent runtime。它負責 agent loop、狀態、權限與事件紀錄，不認識 Discord、音樂或 Grafana。任務由獨立 process 的 plugin 組合而成；工具走 MCP，模型由 OpenAI 相容的 API 提供。

```text
plugin ── WebSocket/JSON-RPC ──> core ── OpenAI 相容 API ──> LLM
                                   │
                                   └── MCP/HTTP ──> tool server
```

- **重啟後接續**：事件先寫入 SQLite 才對外回覆，core 中斷後會接著跑未完成的 run。
- **Session 隔離**：每段對話只屬於建立它的 plugin。
- **工具權限**：每個 agent 只能用列出的工具；敏感參數由 core 填入，模型看不到也改不了。
- **人工核准**：有風險的工具可以先暫停，等人同意再執行。
- **任何語言**：plugin 只要會 WebSocket 和 JSON；只提供工具的 plugin 就是一般的 MCP server。

這是第一版，協定版本 1。[還不支援的功能](#還不支援)列在最後。

## 快速開始

需要：

- Rust 1.99 以上。
- [`uv`](https://docs.astral.sh/uv/)。範例 plugin 的 Python 套件由它處理，不用先建 virtualenv。
- 一個 OpenAI 相容的 endpoint，支援 streaming 與 tool calls。

### 1. 建置

```bash
cargo build --release
```

### 2. 建立 `.env`

在 repo 根目錄執行，再把前三行改成你的 endpoint：

```bash
cat > .env <<EOF
LLM_BASE_URL=https://your-endpoint/v1
LLM_API_KEY=sk-your-key
LLM_DEFAULT_MODEL=your-model
CLI_PLUGIN_TOKEN=$(openssl rand -hex 24)
APPROVAL_PLUGIN_TOKEN=$(openssl rand -hex 24)
CONTEXT_PLUGIN_TOKEN=$(openssl rand -hex 24)
WORKSPACE_TOKEN=$(openssl rand -hex 24)
WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)
EOF
```

- 這會覆蓋既有的 `.env`。已經有的話，只補上缺的那幾行。
- `LLM_BASE_URL` 要包含版本前綴，core 會在後面接 `/chat/completions`。
- Endpoint 不需要金鑰時，`LLM_API_KEY` 也要填一個非空字串。
- 每個 plugin 的 token 都要不同，至少 16 個字元。

**每個 terminal 都要先載入 `.env`。** Core 不會自己讀它；改了之後要重新載入，再重啟 core：

```bash
set -a; source .env; set +a
```

### 3. 啟動

開四個 terminal，各跑一個：

Terminal 1，範例工具：

```bash
uv run plugins/demo_tools/demo_tools.py
```

Terminal 2，core：

```bash
./target/release/rosetta --config examples/config/rosetta.yaml
```

Terminal 3，核准：

```bash
uv run plugins/approval/approval.py
```

Terminal 4，聊天：

```bash
uv run plugins/cli/cli_chat.py --agent assistant
```

Core 印出 `listening on http://127.0.0.1:8787`，chat 出現 `>` 就可以開始。範例設定還列了幾個選用的 server，沒開時 core 會印 `MCP tool server unavailable; retrying server=...`，不影響其他功能。`context` 沒開時，每次回覆前會多等最多 5 秒。

試試看：

| 輸入 | 預期 |
|---|---|
| `lookup billing 的狀態` | 呼叫 `demo.lookup`，回報結果 |
| `deploy web v9` | 顯示 `[waiting for approval]`；到 Terminal 3 輸入 `y` 才會執行 |

Chat 裡 `/reset` 清掉這段對話的歷史，`/quit` 離開，Ctrl-C 取消執行中的 run。其他 terminal 用 Ctrl-C 停止。Plugin 會自動重連，啟動順序不重要。

啟動失敗時，先檢查設定。成功時沒有輸出：

```bash
./target/release/rosetta --check --config examples/config/rosetta.yaml
```

更完整的試用步驟，包含中斷 core 再接續，見 [docs/testing.md](docs/testing.md)。

## 範例 plugin

都在 [plugins](plugins)，需要哪個再開哪個：

| Plugin | 用途 | 說明 |
|---|---|---|
| `cli` | 在 terminal 聊天 | 見上面 |
| `approval` | 在 terminal 核准工具 | 見上面 |
| `demo_tools` | 示範用的假工具 | 見上面 |
| `workspace` | 每個 session 一台 microVM，可以跑 shell、Python 與 git；需要 KVM | [docs/workspace.md](docs/workspace.md) |
| `workspace-slim` | 沒有 KVM 時的 Python 沙盒 | [docs/workspace.md](docs/workspace.md) |
| `skills` | 給 agent 的操作說明，需要時才讀 | [docs/skills-and-context.md](docs/skills-and-context.md) |
| `context` | 每次執行前補入語氣（`SOUL.md`）與使用者資料（`USER.md`） | [docs/skills-and-context.md](docs/skills-and-context.md) |

## 文件

| 想做什麼 | 看這份 |
|---|---|
| 讓 agent 執行程式、處理檔案 | [docs/workspace.md](docs/workspace.md) |
| 加入 skill、語氣與使用者資料 | [docs/skills-and-context.md](docs/skills-and-context.md) |
| 查設定檔的每個欄位 | [docs/configuration.md](docs/configuration.md) |
| 用 Docker 部署、看 log、了解中斷後保留什麼 | [docs/deployment.md](docs/deployment.md) |
| 寫自己的 plugin | [docs/plugins.md](docs/plugins.md) |
| 手動試用與跑測試 | [docs/testing.md](docs/testing.md) |
| 查協定規格 | [docs/protocol.md](docs/protocol.md)；圖解是 [docs/protocol.html](docs/protocol.html)，用瀏覽器開 |
| 了解沙盒的設計與隔離邊界 | [docs/sandbox.md](docs/sandbox.md) |

## 開發

```bash
cargo test --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

Plugin 與沙盒的測試見 [docs/testing.md](docs/testing.md#自動測試)。

## 還不支援

- 即時語音、影像串流。
- 使用者訊息直接夾帶圖片。工具回傳的圖片可以。
- 多個 core 共用一個資料庫。k8s 上是 replica 1。
- 清除舊事件與舊圖片，目前全部保留。
- 沙盒連網。
- 用 plugin 取代 agent loop、LLM provider 或資料庫；這些在 core 內以 Rust trait 擴充。

協定層面的完整清單見 [docs/protocol.md](docs/protocol.md#13-不在-v1-範圍)。
