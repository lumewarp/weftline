# 沙盒：microVM 與 workspace-slim

> 狀態：兩者都已實作。有 `/dev/kvm` 時用 [plugins/workspace](../plugins/workspace)；沒有時用 [plugins/workspace-slim](../plugins/workspace-slim)。協定見 [protocol.md](protocol.md)。

## 結論

有 `/dev/kvm` 時，每個 session 一台 KVM microVM，使用 microsandbox 0.8.4（libkrun）。全部 VM 跑在同一個 sandbox container 裡；core 透過 MCP 呼叫 `workspace.run`、`workspace.import`、`workspace.export` 與 `workspace.view`，不需要認識 microVM。

沒有 `/dev/kvm` 時，用 `workspace-slim`：每次執行一個 Deno 行程，裡面載入 Pyodide，外層由 `jail.py` 套上 Landlock 和 seccomp。它只能跑 Python，不能跑 shell、git 或一般的 Linux 程式；檔案進出、看圖與 session 隔離的用法和 microVM 相同。

- Agent loop、LLM 金鑰、權限、核准和事件紀錄都在 core。沙盒只執行模型給的指令。
- 一個 session 一台 VM 或一個 `/work`。`/work` 在呼叫之間、VM 閒置關閉後、container 重啟後都還在。
- 兩者都沒有網路，也讀不到 server 的環境變數、檔案或別的 session 的檔案。
- microVM 閒置 10 分鐘停止；`workspace-slim` 每次執行都是新的行程。兩者都是 7 天沒有使用就刪除 `/work`。
- 同時最多 4 台 VM 或 4 個執行；超過時 microVM 關掉最久沒用的閒置 VM，`workspace-slim` 排隊最多等 30 秒。
- microVM 的指令是 shell，不是只有 Python。VM 才是邊界，把語言限制成 Python 不會更安全。`workspace-slim` 只有 Python，邊界是三層行程沙盒。

## 為什麼是 microVM

要的是完整的 Linux：shell、Python、套件、git。Pyodide（WASM）做不到這些；Landlock 這類行程沙盒則要自己補檔案和網路規則。

microVM 用 KVM 當邊界，可以跑完整的 Linux，也可以用 `Network.none()` 明確斷網。代價是需要 `/dev/kvm`，而且 microsandbox 還是 beta。

沒有 KVM 時，`workspace-slim` 用 Deno + Pyodide 補上 Python 與檔案。它和主機共用 kernel，隔離比 microVM 弱；只適合沒有 KVM 的主機。只靠 Landlock 也不夠：實測 pathname Unix socket 還能連到允許範圍外的 listener，所以 `workspace-slim` 另外用 seccomp 擋 `connect` 與 `bind`。

## 架構

microVM：

```text
core ── MCP/HTTP ──> server.py ──> session A 的 microVM  (/work)
                         └────────> session B 的 microVM  (/work)

一個 container，內含 server 與所有 microVM；container 需要 /dev/kvm。
```

workspace-slim：

```text
core ── MCP ──> server.py ──> sandbox.py ── 每次呼叫 ──> jail.py ──> deno runner.ts
CLI ── /files ──────┘             │                  Landlock+seccomp     Pyodide
                                  └── /data/sessions/<hash>/work ── 掛成 /work ──┘
```

| 檔案 | 內容 |
|---|---|
| `plugins/workspace_common/files.py` | 暫存區：workspace 是 `$MSB_HOME/files`，workspace-slim 是 `/data/files`；配額預留、原子寫入、檔名清理與過期清除 |
| `plugins/workspace_common/web.py` | 共用的 token 檢查、`/files` 路由與回覆長度限制 |
| `plugins/workspace/server.py` | microVM 的 FastMCP server，提供 `run`、`view`、`import`、`export`；`/files` 路由由 `web.py` 提供 |
| `plugins/workspace/sandbox.py` | VM 的建立、執行、檔案傳輸、看圖與生命週期；唯一使用 microsandbox SDK 的地方 |
| `plugins/workspace/guest/Dockerfile`、`guest/ws-run` | VM 裡的系統與指令包裝 |
| `plugins/workspace/Dockerfile`、`build.sh` | server image，裡面帶著 guest image 檔 |
| `plugins/workspace/test_workspace.py` | 用真的 microVM 跑的測試 |
| `plugins/workspace/test_e2e.py` | 真的 core、假的 LLM 和真的 container 一起測 |
| `plugins/workspace-slim/server.py` | workspace-slim 的 FastMCP server 與 `/files` |
| `plugins/workspace-slim/sandbox.py` | session 目錄、鎖、行程、上限、檔案進出與看圖 |
| `plugins/workspace-slim/jail.py` | 套上 Landlock 與 seccomp，再 exec Deno |
| `plugins/workspace-slim/launch.py` | 組出 jail + Deno 的指令與乾淨環境，啟動自檢 |
| `plugins/workspace-slim/runner.ts` | Pyodide runtime，執行 `run` 與 `view` |
| `plugins/workspace-slim/build.ts`、`packages.txt` | 解開、預先編譯並固定套件 |
| `plugins/workspace-slim/Dockerfile`、`build.sh` | workspace-slim image |
| `plugins/workspace-slim/test_*.py` | runtime、sandbox、server 與 e2e 測試 |

## VM 裡有什麼

Guest image 是固定的 `python:3.12-slim-bookworm`，加上：

- Python 3.12、pandas 3.1.2、scipy 1.18.1、matplotlib 3.11.2、tabulate 0.10.0。
- git 2.39.5、ripgrep 13.0.0。
- 非 root 帳號 `agent`（uid 1000）。`/work` 是它的家目錄，指令在這裡執行。
- `MPLBACKEND=Agg`，畫圖不需要螢幕。

Server 以 uid 1000 執行，container 使用唯讀 rootfs、`--cap-drop ALL` 和 `no-new-privileges`。VM 只看得到自己的 rootfs 和 `/work`。

## 生命週期

| 事件 | 行為 |
|---|---|
| 第一次呼叫 | 建立 VM，約 0.8–0.9 秒；回覆會註明這是新的 VM，`/work` 沒有舊檔案 |
| 呼叫已停止的 VM | 重新啟動，約 0.7–0.8 秒 |
| 呼叫還開著的 VM | 在執行中的 VM 下指令，約 0.05–0.06 秒 |
| 閒置 10 分鐘 | 停止 VM；`/work` 保留 |
| 7 天沒有使用 | 刪除 VM 和 `/work` 的檔案 |
| 同時超過 4 台 | 關掉最久沒用的閒置 VM；都在忙時，新的呼叫最多等 30 秒 |
| 指令逾時或被取消 | 先溫和停止 VM，檔案保留；3 秒內沒停才強制關，這時最後幾秒寫的檔案可能遺失，回覆會說明 |
| VM 停不下來 | 保留它的名額並定時重試；這段期間同一個 session 的新指令不會執行，會請模型稍後再試 |
| 同一個 session 有重疊呼叫 | 新的呼叫先停掉舊的，因為 core 已經放棄舊的 |
| 背景行程占滿 VM，新指令啟動不了 | 停止 VM 並回報原因；檔案保留，下一次呼叫正常 |
| Container 重啟（`docker stop`） | VM 留在 `/msb` volume，下次呼叫重新啟動，檔案還在 |
| Server 或 container 被強制終止 | 下次啟動時收拾殘留的 VM；最後幾秒寫的檔案可能遺失 |

VM 裡的行程在 VM 停止時一起結束。背景行程可以活到 VM 停止，但指令本身結束就回覆，不會等背景行程。

## 上限

| 項目 | 預設 | 超過時 |
|---|---|---|
| 指令時間 | 60 秒，模型最多要求 300 秒 | 停止 VM，回報逾時 |
| VM 記憶體 | 1 GiB | VM 裡的程式被終止 |
| VM CPU | 1 | 變慢 |
| VM 磁碟 | 2 GiB | 寫入失敗 |
| stdout | 32 KiB | 截斷，指令繼續 |
| stderr | 8 KiB | 截斷，指令繼續 |
| 輸出總量 | 50 MiB | 停止 VM |
| 暫存區單檔上限 | 100 MiB | 拒絕（HTTP 413 / 工具錯誤） |
| 暫存區總量 | 5 GiB | 拒絕新檔案（HTTP 507），不提早刪除舊檔 |
| 暫存檔案保留 | 7 天 | 過期即拒絕讀取（404），背景定時刪除 |
| `import` / `export` 期限 | 120 秒 | 停止 VM，回報逾時 |
| `view` 期限 | 30 秒 | 停止 VM，回報逾時 |
| `view` 圖片 | 長邊 1568 px / 5 MiB | 在 VM 內縮圖並重編為 PNG 或 JPEG；server 只驗檔頭與長度 |
| Container | 5 GiB 記憶體、4 CPU | 保護主機 |

這些數字都可以用 `WORKSPACE_*` 環境變數調整；container 的記憶體和 CPU 則是 docker 參數。

## 隔離邊界

- **沒有網路。** VM 使用 `Network.none()`。測試從 VM 內對 container 的監聽端送 TCP、UDP 和 DNS，監聽端收到 0 個封包，DNS 也解析失敗。VM 內有些連線會顯示「連上」，但那是外層的假回應，封包沒有離開。
- **看不到 server 的環境變數和檔案。** 測試在 server 放了一個環境變數 canary，VM 內讀不到。
- **VM 之間分開。** 每台有自己的 rootfs 和 `/work`；VM 內的行程不能讀另一台的檔案。
- **指令以非 root 的 `agent` 執行。** VM 裡的人可以改 VM 內的東西，所以指令的期限由 server 自己計算，工具結果也不用來做權限判斷。
- **VM 被殺掉時 server 還活著。** Container 記憶體不足時，被殺的是 VM 行程；server 回報錯誤，下一次呼叫重新開機。

## 已知限制

- **檔案進出與看圖走非 root 指令，不用 SDK 的 `sb.fs`。** 實測 microsandbox 0.8.4 的 `sb.fs` 在 VM 裡是 root（讀得到 `/etc/shadow`、跟著 symlink 寫出 `/work`），而且讀到沒有 writer 的 FIFO 會卡死整台 VM。改用 `agent` 帳號跑 `exec_stream` 與隔離的 Python helper（`python3 -I`）搬檔案與縮圖；實測 100 MB 進出各約 2–3 秒，FIFO、裝置與超大稀疏檔都會立刻回報錯誤，不影響 VM。
- **知道檔案 ID 與 `WORKSPACE_FILES_TOKEN` 就能讀取。** 暫存區不綁 session；同一個 server 上，如果模型從對話裡拿到別的 session 的檔案 ID，也能 `import`。不要把檔案 ID 貼到公開的地方。
- **只有同一個 run 看得到該 run 的圖。** 之前的 run 只留文字標記，下一則訊息要再看必須重新 `view`。同一個 run 裡圖片每一輪都會重送，依模型不同每張約幾百到兩千多個 token；單次請求上限 10 張、合計 12 MiB。
- **Core 資料庫會保留圖片。** 工具回傳的圖片存在 SQLite（單張最多 5 MiB），v1 不會自動清除舊資料。
- **microsandbox 是 beta。** 版本鎖在 0.8.4；升級時要重跑全部測試，特別是 `ws-run` 和取消時的狀態轉換。已經避開的一個問題：SDK 的呼叫若中途被打斷，約 3–5% 會留下一個鎖，30 分鐘內所有 session 都不能用，重啟也沒用。所以 `sandbox.py` 從不打斷 SDK 呼叫，啟動時也會清掉被強制終止的 server 留下的鎖。
- **一個 `/msb` volume 只能給一個 server 用。** 啟動時清鎖、收拾殘留的 VM，都假設沒有別的 server 在用。
- **不要從 server 的行程直接打開 `/msb/db/msb.db`。** SDK 內建自己的 SQLite，同一個行程裡再用 Python 的 `sqlite3` 開同一個檔案會弄壞它。
- **所有 VM 行程在主機側共用一個帳號。** 它們都用 uid 1000，資料都在同一個 `/msb` volume。如果有人突破 KVM，同一個 container 的其他 VM 都會受影響。
- **7 天的期限看的是主機時鐘。** 主機時間如果突然往前跳超過 7 天，已停止的 VM 會被當成過期刪除。
- **需要 `/dev/kvm`。** 沒有 KVM 的 CI 跑不了測試；k8s 上怎麼提供 `/dev/kvm` 還沒處理。沒有 KVM 時改用下面的 `workspace-slim`。
- **VM 裡沒有網路，所以不能下載套件。** 可用的套件就是 guest image 裡固定的那些。

## workspace-slim：沒有 KVM 的 Python 沙盒

`plugins/workspace-slim` 是沒有 `/dev/kvm` 時的做法。每次執行開一個 Deno 行程，裡面載入 Pyodide（WASM），外層由 `jail.py` 套上 Landlock 和 seccomp。它只能執行 Python 3.14，沒有 shell、git，也不能執行一般的 Linux 程式。

### 三層

| 層 | 擋下什麼 | 沒擋下什麼 |
|---|---|---|
| Deno 權限 | 只給行程讀 `/site`、`/deno-dir`、session 的 `/work` 與這次的 run 目錄，寫 `/work` 與 run 目錄；沒有網路，也沒有 `--allow-run`。Python 的 `subprocess` 在 Pyodide 本來就不支援 | Deno 會跟著既有的 symlink 走出允許的目錄（重現過），所以不能只靠這層 |
| Landlock | 把行程的檔案讀寫限制在列出的路徑；ABI 4 以後也限制 TCP bind/connect；ABI 6 以後限制 abstract Unix socket 與 signal | 舊 kernel 少幾項；pathname Unix socket 在 ABI 7 仍可連到允許範圍外的 listener |
| seccomp | 只允許 `AF_UNIX` socket；擋 `connect`、`bind`、`ptrace`、`mount`、`unshare`、`bpf`、`io_uring_*` 等；擋對別的行程送 signal、改資源限制與優先權；擋 System V 共享記憶體與訊息佇列；`chmod` 和改檔案時間回報成功但不執行 | 不是完整的系統呼叫白名單；新的 syscall 要更新 filter |

這三層要一起用。Deno 的權限是最內層，負責一般路徑；Landlock 是 kernel 的檔案邊界；seccomp 補上 Landlock 在 ABI 7 還擋不住的 pathname Unix socket 與其他危險 syscall。Server 啟動時由 `launch.py` 實際跑一次自檢；Landlock 或 seccomp 不生效就拒絕啟動。

### 一次執行

1. `sandbox.py` 為這次呼叫建立新的 run 目錄（0700），把 `{"op": "run", ...}` 寫進子行程的 stdin，並用 `start_new_session=True` 開一個新的 process group；cwd 是 session 的 `/work`。
2. `jail.py` 關掉繼承的 fd，設定 `oom_score_adj=500`、關掉 core dump、`RLIMIT_FSIZE=256 MiB`、最多開 512 個檔案，套上 Landlock 與 seccomp，再 exec Deno。
3. `runner.ts` 刪掉 `localStorage`、`caches` 等瀏覽器儲存，把 session 的 `/work` 掛成 `/work`，把 `/site` 掛成 `/site`，設定 `sys.path`（`/work` 在前、`/site` 在後）、`MPLBACKEND=Agg`、`MPLCONFIGDIR=/site/.mplconfig`，然後用 Pyodide 執行 Python。
4. 使用者程式的 stdout 與 stderr 直接走管線；最後一個運算式的值、traceback 或 `view` 的結果寫進 run 目錄的 `result.json`，最多 256 KiB。runner 不限制輸出，`sandbox.py` 才限制。
5. `sandbox.py` 用 pidfd 等子行程結束，每 100 ms 讀一次 `/proc/<pid>/stat` 加總 process group 的 RSS，每 250 ms 掃一次 `/work` 與 run 目錄的用量。逾時、記憶體、磁碟、輸出上限或取消都會 kill 整個 process group。
6. `sandbox.py` 用 no-follow 開 `result.json` 與圖片，只接受一般檔案，檢查欄位與大小；有問題就當這次執行失敗。

每次執行都是新的行程，Python 變數、import 的狀態與背景執行緒都不會留到下一次；只有 `/work` 的檔案會留。同一個 session 有新呼叫時，舊的執行會先被終止，因為 core 已經放棄它。

### 儲存

- Session 資料夾：`/data/sessions/<sha256(session_id)>/work`，權限 0700；`last_used` 存在同一個 session 資料夾。
- 每次執行的 run 目錄：`/data/runs/run-<hex>`；結束後刪除。
- 上傳暫存區：`/data/files`；單檔 100 MiB、總量 5 GiB、保留 7 天。
- 一個 `/data` 只能給一個 server 用；`start()` 會對 `/data/.server.lock` 上鎖。
- Container 重啟後 `/work` 還在；7 天沒有使用就刪除。

`/data` 是 image 裡唯一可寫的持久位置；`/tmp` 是 container 的暫存 tmpfs，重啟就不見。`/app`、`/site`、`/deno-dir` 都是 root 擁有、不可寫；server 以 uid 1000 執行，持久資料只有 `/data`。

### 上限

| 項目 | 預設 | 環境變數與說明 |
|---|---|---|
| 執行時間 | 60 秒，最多 300 秒 | `WORKSPACE_DEFAULT_TIMEOUT_SECONDS`、`WORKSPACE_MAX_TIMEOUT_SECONDS` |
| Python 記憶體 | 768 MiB | `WORKSPACE_PYTHON_MEMORY_MIB`；超過時 Python 得到 `MemoryError` |
| 行程記憶體 | 1 GiB | `WORKSPACE_PROCESS_MEMORY_MIB`；超過時終止整個 process group |
| 同時執行 | 4 個 | `WORKSPACE_MAX_PROCESSES`；排隊最多等 30 秒（`WORKSPACE_SLOT_WAIT_SECONDS`） |
| `/work` 大小 | 1 GiB | `WORKSPACE_SESSION_MAX_BYTES`；超過時終止，檔案保留。之後單檔上限降到 256 KiB，所以只能刪檔，直到低於上限。已刪除但還開著的檔案也算 |
| `/work` 檔案數 | 10,000 | `WORKSPACE_SESSION_MAX_FILES`；超過時終止，檔案保留 |
| stdout | 32 KiB | `WORKSPACE_STDOUT_CAP_BYTES`；截斷，程式繼續 |
| stderr | 8 KiB | `WORKSPACE_STDERR_CAP_BYTES`；截斷，程式繼續 |
| 輸出總量 | 50 MiB | `WORKSPACE_TOTAL_OUTPUT_CAP_BYTES`；超過時終止 |
| 執行緒 | 64 個 | 固定值；超過時終止 |
| 沙盒內單檔 | 256 MiB | 固定值（`RLIMIT_FSIZE`）；寫到超過時 Python 中止，回報原因 |
| `import` / `export` 期限 | 120 秒 | `WORKSPACE_FILE_TIMEOUT_SECONDS` |
| `view` 期限 | 60 秒 | `WORKSPACE_VIEW_TIMEOUT_SECONDS` |
| 暫存區單檔 | 100 MiB | `WORKSPACE_FILES_MAX_BYTES`；超過回 413 |
| 暫存區總量 | 5 GiB | `WORKSPACE_FILES_TOTAL_BYTES`；滿了回 507 |
| 暫存檔保留 | 7 天 | `WORKSPACE_FILES_EXPIRE_SECONDS` |
| 上傳停頓 | 30 秒 | `WORKSPACE_FILES_STALL_SECONDS`；無資料就中止（408） |
| `view` 圖片 | 長邊 1568 px / 5 MiB | 在沙盒裡縮圖並重編為 PNG 或 JPEG |
| 沒有使用 | 7 天 | `WORKSPACE_EXPIRE_SECONDS`；刪除 `/work` |
| Container | 5 GiB 記憶體、4 CPU | 保護主機 |

### 量測

在 x86_64、Linux 6.18、Landlock ABI 7、4 CPU 的 hardened container 量到：

| 工作 | 時間 | 峰值 RSS |
|---|---:|---:|
| `1+1` | 1.52 秒 | 169 MiB |
| pandas 讀寫 CSV | 2.71 秒 | 353 MiB |
| pandas + scipy + matplotlib 畫圖 | 5.08 秒 | 613 MiB |

Server 閒置約 59 MiB；4 個平行 pandas 執行時 server RSS 約 61 MiB，另外有 4 個 Deno 行程。Image 約 547 MB。

### 比 microVM 弱

- **共用 kernel。** 所有沙盒和主機共用同一個 kernel；kernel 有漏洞就可能被突破。Landlock 與 seccomp 是行程層的邊界，不是硬體虛擬化。
- **一個 uid。** Container 裡的 server 與所有沙盒行程都是 uid 1000；如果一個沙盒被突破，它和同一個 container 的其他沙盒、server 有相同的 uid。`/data` 的檔案權限與 Landlock 仍把它們分開。
- **記憶體與磁碟用輪詢。** 每 100 ms / 250 ms 檢查一次，短時間大量寫入或配置會超過一些，最後由 container 的記憶體與 `RLIMIT_FSIZE` 擋住；`/work` 沒有硬體磁碟配額。
- **舊 kernel 保護較少。** Landlock ABI 4 以前沒有 TCP 限制，ABI 6 以前沒有 abstract socket 與 signal 限制；seccomp 仍會擋 `connect` / `bind`，但這是兩層中的一層。這裡只在 ABI 7 測過。
- **不是完整的 syscall 白名單。** seccomp 只擋已知危險的 syscall；新的 syscall 要更新 `jail.py`。
- **Server 有網路。** Container 要收 MCP 與 `/files`，所以 server 可以連外；沙盒行程的網路由 Deno 和 seccomp 擋下。

### 已知限制

- **沒有 subprocess、multiprocessing 或 shell。** 只能跑 Python；需要 shell 的工作要用 `workspace`。
- **檔案權限與時間不能改。** 所有 session 共用一個 uid，而 Landlock 不管權限和時間，所以 `os.chmod`、`os.utime` 沒有作用，但不會報錯，`shutil.copy` 照常可用。
- **看得到別的檔案是否存在。** Landlock 不限制 `stat`。如果 Deno 的權限被突破，知道完整路徑的程式可以看到檔案大小與時間，但讀不到內容。
- **沒有 symlink。** `os.symlink` 會讓 runner 停止；`/work` 的檔案進出也用 no-follow。
- **套件固定在 image 裡。** 目前有 pandas、scipy、matplotlib、tabulate、Pillow 與 sqlite3；沒有 pip、沒有網路。要加套件，編輯 `plugins/workspace-slim/packages.txt`，加上套件與所有 transitive dependency 的精確 `name==version`，再重建 image。套件必須有 Pyodide 版本；`build.ts` 會檢查版本與 import。`torch` 這類沒有 Pyodide 版本的不能用。
- **Python 3.14（Pyodide 314.0.8）。** 不是主機的 Python；C extension 只能用在 image 裡預先編譯好的套件。
- **`import` / `export` 要有 `WORKSPACE_FILES_TOKEN`。** 沒有設定時只開放 `run` 與 `view`。
- **一次一個行程。** 同一個 session 的新呼叫會終止舊的；沒有背景行程可以留著。
- **`/data` 只能給一個 server 用。** 啟動時會鎖住；第二個 server 會拒絕啟動。
- **7 天的期限看主機時鐘。** 主機時間往前跳超過 7 天，session 會被當成過期刪除。
- **aarch64 與 Landlock ABI 1–6 沒在這裡測過。** 程式有對應的 seccomp table 與 ABI fallback，但實測只有 x86_64 / ABI 7。

## 還沒做

- 開放網路；需要的話要另外的 proxy，網域允許清單擋不住有心人。
- k8s 上的 `/dev/kvm` device plugin（只有 `workspace` 需要）。
- 升級 microsandbox 到 0.9 之後的版本；到時要重新評估額外的隔離和目前的 container 設定。
- `workspace-slim` 的套件升級與更多套件；目前每次都要重建 image。
