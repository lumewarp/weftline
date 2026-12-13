# Skills 與 context

這兩個 plugin 分開處理兩種資料：

- **`plugins/skills`**（MCP tool server）：一個唯讀的 skill 資料夾，提供 `skills.view` 工具。所有 skill 的名稱與簡介直接放在工具說明裡，模型在需要時再讀全文與附檔。
- **`plugins/context`**（Rosetta `run.before` mutate hook）：每個 run 開始前從磁碟讀取 `SOUL.md`（語氣與行為準則）與該使用者的 `USER.md`（背景資訊），補進請求裡。

兩者都不寫入磁碟，也不讓模型修改內容。

啟動（各用一個 terminal，先載入 `.env`）：

```bash
uv run plugins/skills/skills.py
```

```bash
uv run plugins/context/context.py
```

預期分別看到：

```text
skills: http://127.0.0.1:8002/mcp (1 skills)
context: reading SOUL.md and USER.md from .../examples/config/context
```

兩個都是選用的。沒開 skills 時，core 只是少了 `skills.view`；沒開 context 時，每個 run 開始前會先等 hook 最多 5 秒，再照常執行。

## Skills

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

## SOUL 與 USER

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

## 上限與環境變數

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

## 手動測試

照 [README](../README.md#快速開始) 啟動 demo tools、core、approval、skills、context 與 chat（加上 `--user alice` 方便測試）：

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
