# 沙盒評估（草稿）

> 狀態：設計評估，還沒有實作或測試。協定見 [protocol.md](protocol.md)。

## 結論

協定撐得住「每個 Discord 使用者有自己的沙盒和人設」，而且 core 不需要認識沙盒。做法是寫一個 **workspace plugin**，它同時使用兩個接點：

- **Hook**（`run.before`）：讀出這個人的 `SOUL.md`，補入 run
- **Tool**（MCP）：按需啟動沙盒，執行程式、讀寫檔案

## Agent 在沙盒外，沙盒只放工作區

| | Agent loop 在 core（採用） | 每人的沙盒裡各跑一個 agent |
|---|---|---|
| LLM 金鑰 | 只在 core | 每個沙盒都拿得到，使用者的程式可能偷走 |
| 純聊天 | 不用啟動沙盒 | 每個人都要有一個執行中的沙盒 |
| 權限、核准、紀錄 | 由 core 統一執行 | 在使用者能動手腳的環境裡，不可信 |
| 中斷後接續 | 用 core 的事件紀錄 | 每個沙盒要自己處理 |

對使用者來說，體驗仍然是「我有一個自己的環境」。

## 誰負責什麼

| | 負責 |
|---|---|
| **Discord plugin** | 決定這次對話用哪個工作區、哪份人設，要不要共用也在這裡設定 |
| **Workspace plugin** | 檔案怎麼存、怎麼載入、何時開關沙盒、同時寫入怎麼處理 |
| **Core** | 把 Discord plugin 給的 ID 可靠地傳給 workspace plugin，不讓模型更改。不知道有沙盒或檔案 |

Discord plugin 在 context 附上兩個 ID，內容由它自己決定：

| 想要的效果 | `workspace_id` | `profile_id` |
|---|---|---|
| 全部共用 | `user-7` | `user-7` |
| 檔案分開，人設共用 | `user-7/guild-3` | `user-7` |
| 全部分開 | `user-7/guild-3` | `user-7/guild-3` |
| 整個頻道共用檔案 | `channel-42` | `user-7` |

更改共用方式只需要改 Discord plugin 的設定，core 和 workspace plugin 都不用動。

## 三種檔案

| 類型 | 內容 | 在沙盒裡 | 範圍 | 怎麼修改 |
|---|---|---|---|---|
| **可丟棄** | 程式、暫存檔、下載的 metrics | 可讀寫 | 一個 session | 直接寫，沙盒關閉就消失 |
| **不可更新** | `SOUL.md`、`AGENT.md` | 唯讀 | `profile_id` | 只能由使用者修改，或 agent 提出後由使用者確認 |
| **可修改** | `memory/`、`files/` | 唯讀副本 | `workspace_id` | 透過 `save_file` 存回 |

「可修改」的檔案在沙盒裡也是唯讀副本，要保留成果時必須明確呼叫 `save_file`。這樣 `run_code` 只會動到暫存區，需要處理同時寫入的就只剩 `save_file`。

代價是直接在原地修改大型專案會比較不方便，需要先複製到暫存區，再存回改過的檔案。

## 按需啟用

暫存目錄**一個 session 一個**，行程則每次執行才開。持久檔案放在沙盒外：

1. 使用者傳訊息時，hook 直接從儲存讀取人設。**純聊天到這裡為止，不開沙盒。**
2. 模型第一次呼叫 `run_code` 時才啟動沙盒，並由 workspace plugin 放入檔案副本。
3. 執行完就結束行程，把記憶體還回去。同一個 session 的暫存目錄保留，下次執行還讀得到，但 Python 變數不會保留。
4. Session 閒置一段時間後刪除暫存目錄，已存回的檔案不受影響。

每次執行都要重新載入套件（pandas 約 4 秒），換來的是閒置時不占記憶體。

Incident agent 用同一套機制，只是沒有 `workspace_id` 和 `profile_id`，所以只有可丟棄的檔案。

## 同時使用的 race condition

Core 讓同一個 session 依序執行，但同一個人的兩個 session 會同時進行，並可能共用檔案。這由 workspace plugin 處理：

| 情況 | 處理 |
|---|---|
| 兩邊同時跑程式 | 各有自己的沙盒和暫存區，互不影響 |
| 兩邊都讀了 v1，先後存回 | `save_file` 要帶讀到的版本。第一個成功變成 v2，第二個收到 `conflict`，由模型重讀後再改 |
| 兩邊同時新增記憶 | 每則記憶是獨立檔案，只新增，不互相覆蓋 |
| 對話途中人設被修改 | 進行中的 run 用開始時的版本，下一個 run 才用新版 |
| 讀到寫一半的檔案 | 先寫入暫存檔，完成後一次替換 |
| 同一個 session 重疊執行 | 以 session 為單位加鎖，一次只有一個行程使用暫存目錄 |
| 正要刪除暫存目錄時又有呼叫 | 用同一把鎖，刪除前再確認沒有執行中的工作 |
| Core 重啟，但沙盒裡的程式還在跑 | 用 `call_id` 認出是同一次執行。新的執行要等舊的結束或先終止它 |

不採用「同一個人一次只能跑一個 run」，因為一個長任務會卡住他其他頻道的對話；而且等待核准的 run 不占名額，這個限制也擋不住所有情況。

## 人設不是權限

`SOUL.md` 是使用者能寫的內容，所以要當成不可信的資料：

- 寫「你可以重啟伺服器」沒有作用。可用的工具只由 core 的設定決定。
- 它排在 agent 的 `prompt` 之後，也不能改模型或限制。
- **Agent 要改 `SOUL.md` 或 `AGENT.md` 時，需要使用者確認。** 否則它讀到的惡意網頁或訊息，可能把指令寫進去，之後每次對話都生效。
- `memory/` 可以讓 agent 自己寫，但只以 `background` 補入，不當成指示。

確認流程使用 `tool.before` 的核准 hook。確認的人必須是人設的擁有者。

## 設定範例

```yaml
plugins:
  workspace:
    token: ${WORKSPACE_PLUGIN_TOKEN}
    allow: ["hook:run.before"]
    context: [discord.profile_id, discord.workspace_id]

tools:
  workspace:
    url: http://workspace:8000/mcp

agents:
  discord-bot:
    tools:
      workspace.run_code:
        bind:
          session_id: core.session_id
          workspace_id: discord.workspace_id
      workspace.read_file:
        replay: safe
        bind:
          session_id: core.session_id
          workspace_id: discord.workspace_id
      workspace.save_file:
        bind:
          session_id: core.session_id
          workspace_id: discord.workspace_id
    hooks:
      - plugin: workspace
        point: run.before
        mode: mutate
        timeout: 2s
        on_failure: continue

  incident:
    tools:
      workspace.run_code:
        bind:
          session_id: core.session_id
          workspace_id: { omit: true }   # 沒有工作區，也不能讓模型自己填
```

Incident agent 一定要把 `workspace_id` 設為 `omit`。否則這個參數會露給模型，惡意的 log 內容可能誘導它讀取某個使用者的檔案。Workspace plugin 收到沒有 `workspace_id` 的呼叫時，只提供暫存目錄。

`save_file` 中斷後不自動重跑。若模型重試，版本檢查會擋下重複寫入。

## 執行環境

所有 session 共用**一個沙盒 container**，在裡面切分。這個 container 必須和 core 分開，裡面不放任何金鑰。

在 Docker 預設安全設定下實測（2026-12-12，Linux 6.18，WSL2）：

| 做法 | 預設設定能不能用 | 測試結果 |
|---|---|---|
| **microsandbox 0.8.4（libkrun microVM）** | 能，但要給 `/dev/kvm` | 非 root、移除所有 capability 也能跑。主機檔案、環境變數、內網都讀不到，可完全斷網，有完整 Linux |
| **Deno + Pyodide（WASM）** | 能，不需任何權限 | 讀主機檔案、讀環境變數、啟動程式、連網都被擋下 |
| Landlock | 能，不需任何權限 | 檔案和 TCP 被擋下，**UDP 沒擋住**，要再用 seccomp 補 |
| bubblewrap | 不能 | 關閉 container 的 seccomp 後才能用。檔案和行程都有隔離 |
| gVisor | 沒測 | 通常每個 session 一個 container，需要動到節點 |

**決定：v1 用 Deno + Pyodide，只支援 Python。** k8s 上是一個固定的 pod，不會隨 session 增加。沙盒藏在 MCP 工具後面，日後要換成下面的 microsandbox，或 k8s 上的 agent-sandbox + gVisor，core 和 Discord plugin 都不受影響。

### Deno + Pyodide

每次執行開一個 Deno 行程，Deno 只允許讀取套件目錄。只能執行 Python，沒有 shell、git，也不能執行一般的 Linux 程式。

**預裝套件**：寫在 `packages.txt`，建 image 時下載並固定版本，執行時離線載入。範例在 [examples/python-sandbox](../examples/python-sandbox)，已在斷網、唯讀、非 root 的 container 測過。

- Pyodide 內建支援 300 多個，包含 numpy、scikit-learn、statsmodels、pyarrow、polars、duckdb。
- 其他套件必須是純 Python。含 C 或 Rust 的（例如 `psycopg2-binary`）會在建 image 時失敗。
- `torch`、`prophet` 不在內建清單裡。
- 只載入程式有 `import` 的套件，所以多裝只會增加 image 大小，不會拖慢其他執行。
- 把套件清單寫進 `run_code` 的工具說明，模型才知道能用什麼。

每個行程的記憶體（實測，資料另計）：

| 載入 | 記憶體 |
|---|---|
| 只有 Python | 約 120 MB |
| pandas | 約 340 MB |
| pandas、scipy、matplotlib | 約 590 MB |

記憶體是這裡的瓶頸，所以要限制同時執行的數量，其他的排隊。同時 2 個、pod 上限 2 GB 是合理的起點。

### 備案：microsandbox

每個 session 一個 microVM，全部開在同一個沙盒 container 裡。

| 項目 | 測試結果 |
|---|---|
| 開機並執行一次 | 約 0.8 秒（image 已下載） |
| 同時開 8 個 | 共約 1.2 秒 |
| 在開著的 VM 執行指令 | 約 0.1 秒 |
| 每個閒置 VM 的記憶體 | 約 56 MB |
| 100 萬筆分組計算 p95 | 0.11 秒（原生 0.06 秒） |

- **預設可以連外網**，所以要明確設定 `--no-net`，需要時再加允許清單。
- 掛載為唯讀的 `SOUL.md`，在 VM 裡用 root 也改不了。
- 官方標示為 **beta，預期會有不相容的變更**。版本要鎖定，並只在 workspace plugin 裡使用。
- 官方有 MCP server，但不直接給 agent 使用。它提供建立和管理沙盒的工具，等於讓模型決定用哪個沙盒。

`/dev/kvm` 從哪來：

| 環境 | 狀況 |
|---|---|
| 自架實體機 | 通常可以，要在 BIOS 開啟虛擬化 |
| VPS | 看供應商有沒有開放巢狀虛擬化 |
| EC2 | [部分機型支援](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/amazon-ec2-nested-virtualization.html)，例如 M7i、M8i、C7i、C8i |
| GKE | [要在節點上啟用](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/nested-virtualization)，文件要求 pod 設為 privileged |

k8s 上用 device plugin 提供 `/dev/kvm`，理論上可以避免 privileged，還沒測試。

### 共用 container 的限制

- **隔離被突破時，同一個 container 裡所有人的資料都會受影響。** 所以持久檔案只由 workspace plugin 在另一個 container 保管，需要時才送入副本。
- **資源會互相影響。** 每個 VM 或行程都要限制記憶體、CPU 時間和執行時間，否則一個人用光記憶體，其他人也會中斷。
- 以上測試只確認基本的限制有效，不是完整的安全測試。

## 還沒決定

1. **個人沙盒能不能連網？** 預設禁止。若要下載資料，需要允許清單。
2. **容量上限和刪除方式。** 每個工作區能存多少，以及使用者怎麼要求清空。
