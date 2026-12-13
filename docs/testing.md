# 測試

## 用真實 endpoint 手動測試

先照 [README](../README.md#快速開始) 啟動四個 terminal。Workspace 的手動測試在 [workspace.md](workspace.md#手動測試)，skills 與 context 的在 [skills-and-context.md](skills-and-context.md#手動測試)。

以下每一步都要用實際的 endpoint。若 endpoint 或 proxy 會 buffer，streaming 和 timeout 的表現會不一樣。

### 答案逐字出現

在 chat 輸入：

```text
你好，請用三句話介紹自己。
```

預期文字一段一段出現，最後 `>` 回來。

如果一次全部出現，先確認 endpoint 支援 SSE，且 proxy 沒有開啟 buffering。Core 收到 chunk 就送出 `message.delta`，chat 收到就印出來；不是等完整回覆才印。如果完全沒有回覆，先看 core 的 stderr，確認 `LLM_BASE_URL`、`LLM_DEFAULT_MODEL` 與金鑰。

### 一次 tool call：lookup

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

### deploy：核准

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

### deploy：拒絕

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

### 在回答中途 kill -9 core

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

### 在等待核准時 kill -9 core

送出 deploy，等到 approval 顯示核准問題，但先不要回答。用上面的 `pgrep` 找 PID，然後 `kill -9 <PID>`，再重新啟動 core。

Chat 和 approval 會自己重連；approval 可能保留原本的提示，也可能再顯示一次，回答一次就好。輸入 `y` 之後，預期 deploy 只執行一次：demo tools 只多一行，回覆裡的 `runs` 只增加 1。

如果執行兩次，先確認沒有兩個 core 指向同一個資料庫，並看 approval 是否對同一個 `hook_id` 送出兩次決定。Core 會至少送達一次 `hook.call`，approval 必須用 `hook_id` 去重。

### 回報問題

請附上：

- Core 的 stderr。
- Chat 與 approval 的 stderr。
- Demo tools 的 stdout 與 stderr。
- 你的 endpoint 或 proxy 的錯誤回應。
- `./target/release/rosetta --version` 的輸出。

送出前移除敏感資料：`.env` 內容、`Authorization` header、plugin token、API key、endpoint 網址、`.rosetta-approval.json` 裡面的工具參數，以及任何你不想公開的 prompt。Core 的設定錯誤訊息會把引號中的值換成 `***`，但不要只依賴這個行為。

## 自動測試

這些都用假的模型，不會呼叫真的 endpoint。

### Core

```bash
cargo test --workspace --all-features
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

`--all-features` 會開啟 `test-hooks`：`tests/crash.rs` 用它在每個資料庫交易的前後中斷真正的 binary，沒開就不會跑。這個 feature 只給測試用，release build 不要開。

`examples/config` 由 `cargo test -p rosetta --test config` 檢查。

### Plugin

`test_knowledge_e2e.py` 用真的 core 測 skills 與 context。它預設找 debug binary，找不到就略過：

```bash
cargo build
for test in plugins cli_files skills context knowledge_e2e; do
  uv run plugins/tests/test_$test.py
done
```

### 沙盒

先[建置 image](workspace.md#建置)。端對端測試用真的 core 和真的 container，各約 40 秒，會自己啟動和清掉 container：

```bash
cargo build --release
uv run plugins/workspace/test_e2e.py
uv run plugins/workspace-slim/test_e2e.py
```

`workspace` 的完整測試在 image 裡跑，需要 KVM，約 2 分鐘：

```bash
docker run --rm --name rosetta-workspace-test \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 4g --memory-swap 4g --pids-limit 512 --cpus 4 \
  -v rosetta-workspace-test-msb:/msb \
  rosetta-workspace python -m unittest -v /app/test_workspace.py
docker volume rm rosetta-workspace-test-msb
```

`workspace-slim` 也在 image 裡跑，分別檢查隔離、上限與行程管理、MCP server，約 2 分鐘：

```bash
for test in runtime sandbox server; do
  docker run --rm \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp:rw,size=256m \
    --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
    -v rosetta-workspace-slim-test-data:/data \
    rosetta-workspace-slim python -m unittest -v /app/test_$test.py
done
docker volume rm rosetta-workspace-slim-test-data
```
