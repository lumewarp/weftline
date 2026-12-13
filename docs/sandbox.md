# 沙盒的設計

這份說明兩種沙盒怎麼做、擋得住什麼、擋不住什麼。怎麼建置、啟動、使用，以及生命週期與上限，見 [workspace.md](workspace.md)。

## 共同原則

- Agent loop、LLM 金鑰、權限、核准和事件紀錄都在 core。沙盒只執行模型給的程式，core 透過 MCP 呼叫它，不需要認識沙盒。
- 模型寫的程式一律當成不可信。它不能碰到網路、server 的環境變數與檔案，以及別的 session。
- 每個 session 有自己的 `/work`。`workspace` 一個 session 一台 VM；`workspace-slim` 每次執行一個新的行程。

## 為什麼有兩種

要的是完整的 Linux：shell、Python、套件、git。Pyodide（WASM）做不到這些；Landlock 這類行程沙盒則要自己補檔案和網路規則。

所以主要的做法是 microVM（`workspace`，使用 microsandbox 0.8.4，底層是 libkrun）。它用 KVM 當邊界，可以跑完整的 Linux，也可以用 `Network.none()` 明確斷網。代價是需要 `/dev/kvm`，而且 microsandbox 還是 beta。VM 才是邊界，所以不必把語言限制成 Python。

沒有 KVM 的主機用 `workspace-slim`：Deno + Pyodide，外層再套 Landlock 與 seccomp。它只有 Python 與檔案，而且和主機共用 kernel，隔離比 microVM 弱。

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

## workspace：microVM

### VM 裡有什麼

Guest image 是固定的 `python:3.12-slim-bookworm`，加上：

- Python 3.12、pandas 3.1.2、scipy 1.18.1、matplotlib 3.11.2、tabulate 0.10.0。
- git 2.39.5、ripgrep 13.0.0。
- 非 root 帳號 `agent`（uid 1000）。`/work` 是它的家目錄，指令在這裡執行。
- `MPLBACKEND=Agg`，畫圖不需要螢幕。

Server 以 uid 1000 執行，container 使用唯讀 rootfs、`--cap-drop ALL` 和 `no-new-privileges`。VM 只看得到自己的 rootfs 和 `/work`。

### 隔離邊界

- **沒有網路。** VM 使用 `Network.none()`。測試從 VM 內對 container 的監聽端送 TCP、UDP 和 DNS，監聽端收到 0 個封包，DNS 也解析失敗。VM 內有些連線會顯示「連上」，但那是外層的假回應，封包沒有離開。
- **看不到 server 的環境變數和檔案。** 測試在 server 放了一個環境變數 canary，VM 內讀不到。
- **VM 之間分開。** 每台有自己的 rootfs 和 `/work`；VM 內的行程不能讀另一台的檔案。
- **指令以非 root 的 `agent` 執行。** VM 裡的人可以改 VM 內的東西，所以指令的期限由 server 自己計算，工具結果也不用來做權限判斷。
- **VM 被殺掉時 server 還活著。** Container 記憶體不足時，被殺的是 VM 行程；server 回報錯誤，下一次呼叫重新開機。

### microVM 的已知限制

- **檔案進出與看圖走非 root 指令，不用 SDK 的 `sb.fs`。** 實測 microsandbox 0.8.4 的 `sb.fs` 在 VM 裡是 root（讀得到 `/etc/shadow`、跟著 symlink 寫出 `/work`），而且讀到沒有 writer 的 FIFO 會卡死整台 VM。改用 `agent` 帳號跑 `exec_stream` 與隔離的 Python helper（`python3 -I`）搬檔案與縮圖；實測 100 MB 進出各約 2–3 秒，FIFO、裝置與超大稀疏檔都會立刻回報錯誤，不影響 VM。
- **知道檔案 ID 與 `WORKSPACE_FILES_TOKEN` 就能讀取。** 暫存區不綁 session；同一個 server 上，如果模型從對話裡拿到別的 session 的檔案 ID，也能 `import`。不要把檔案 ID 貼到公開的地方。
- **只有同一個 run 看得到該 run 的圖。** 之前的 run 只留文字標記，下一則訊息要再看必須重新 `view`。同一個 run 裡圖片每一輪都會重送，依模型不同每張約幾百到兩千多個 token；單次請求上限 10 張、合計 12 MiB。
- **Core 資料庫會保留圖片。** 工具回傳的圖片存在 SQLite（單張最多 5 MiB），v1 不會自動清除舊資料。
- **microsandbox 是 beta。** 版本鎖在 0.8.4；升級時要重跑全部測試，特別是 `ws-run` 和取消時的狀態轉換。已經避開的一個問題：SDK 的呼叫若中途被打斷，約 3–5% 會留下一個鎖，30 分鐘內所有 session 都不能用，重啟也沒用。所以 `sandbox.py` 從不打斷 SDK 呼叫，啟動時也會清掉被強制終止的 server 留下的鎖。
- **一個 `/msb` volume 只能給一個 server 用。** 啟動時清鎖、收拾殘留的 VM，都假設沒有別的 server 在用。
- **不要從 server 的行程直接打開 `/msb/db/msb.db`。** SDK 內建自己的 SQLite，同一個行程裡再用 Python 的 `sqlite3` 開同一個檔案會弄壞它。
- **所有 VM 行程在主機側共用一個帳號。** 它們都用 uid 1000，資料都在同一個 `/msb` volume。如果有人突破 KVM，同一個 container 的其他 VM 都會受影響。
- **7 天的期限看的是主機時鐘。** 主機時間如果突然往前跳超過 7 天，已停止的 VM 會被當成過期刪除。
- **需要 `/dev/kvm`。** 沒有 KVM 的 CI 跑不了測試；k8s 上怎麼提供 `/dev/kvm` 還沒處理。沒有 KVM 時改用 `workspace-slim`。
- **VM 裡沒有網路，所以不能下載套件。** 可用的套件就是 guest image 裡固定的那些。

## workspace-slim：Deno 與 Pyodide

每次執行開一個 Deno 行程，裡面載入 Pyodide（WASM），外層由 `jail.py` 套上 Landlock 和 seccomp。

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
- 上傳暫存區：`/data/files`。
- `start()` 會對 `/data/.server.lock` 上鎖，第二個 server 會拒絕啟動。
- Session 的 `/work` 超過大小上限後，單檔上限降到 256 KiB，所以只能刪檔，直到低於上限。已刪除但還開著的檔案也算進用量。

`/data` 是 image 裡唯一可寫的持久位置；`/tmp` 是 container 的暫存 tmpfs，重啟就不見。`/app`、`/site`、`/deno-dir` 都是 root 擁有、不可寫；server 以 uid 1000 執行，持久資料只有 `/data`。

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
- **一個 uid。** Container 裡的 server 與所有沙盒行程都是 uid 1000；如果一個沙盒被突破，它和同一個 container 的其他沙盒、server 有相同的 uid。檔案權限分不開它們，靠的是 Landlock 與 seccomp。
- **記憶體與磁碟用輪詢。** 每 100 ms / 250 ms 檢查一次，短時間大量寫入或配置會超過一些，最後由 container 的記憶體與 `RLIMIT_FSIZE` 擋住；`/work` 沒有硬體磁碟配額。
- **舊 kernel 保護較少。** Landlock ABI 4 以前沒有 TCP 限制，ABI 6 以前沒有 abstract socket 與 signal 限制；seccomp 仍會擋 `connect` / `bind`，但這是兩層中的一層。這裡只在 ABI 7 測過。
- **不是完整的 syscall 白名單。** seccomp 只擋已知危險的 syscall；新的 syscall 要更新 `jail.py`。
- **Server 有網路。** Container 要收 MCP 與 `/files`，所以 server 可以連外；沙盒行程的網路由 Deno 和 seccomp 擋下。

### workspace-slim 的已知限制

- **沒有 subprocess、multiprocessing 或 shell。** 只能跑 Python；需要 shell 的工作要用 `workspace`。
- **檔案權限與時間不能改。** 所有 session 共用一個 uid，而 Landlock 不管權限和時間，所以 `os.chmod`、`os.utime` 沒有作用，但不會報錯，`shutil.copy` 照常可用。
- **看得到別的檔案是否存在。** Landlock 不限制 `stat`。如果 Deno 的權限被突破，知道完整路徑的程式可以看到檔案大小與時間，但讀不到內容。
- **沒有 symlink。** `os.symlink` 會讓 runner 停止；`/work` 的檔案進出也用 no-follow。
- **套件固定在 image 裡。** 目前有 pandas、scipy、matplotlib、tabulate、Pillow 與 sqlite3；沒有 pip、沒有網路。要加套件，編輯 `plugins/workspace-slim/packages.txt`，加上套件與所有 transitive dependency 的精確 `name==version`，再重建 image。套件必須有 Pyodide 版本；`build.ts` 會檢查版本與 import。`torch` 這類沒有 Pyodide 版本的不能用。
- **Python 3.14（Pyodide 314.0.8）。** 不是主機的 Python；C extension 只能用在 image 裡預先編譯好的套件。
- **一次一個行程。** 同一個 session 的新呼叫會終止舊的；沒有背景行程可以留著。
- **7 天的期限看主機時鐘。** 主機時間往前跳超過 7 天，session 會被當成過期刪除。
- **aarch64 與 Landlock ABI 1–6 沒在這裡測過。** 程式有對應的 seccomp table 與 ABI fallback，但實測只有 x86_64 / ABI 7。

## 還沒做

- 開放網路；需要的話要另外的 proxy，網域允許清單擋不住有心人。
- k8s 上的 `/dev/kvm` device plugin（只有 `workspace` 需要）。
- 升級 microsandbox 到 0.9 之後的版本；到時要重新評估額外的隔離和目前的 container 設定。
- `workspace-slim` 的套件升級與更多套件；目前每次都要重建 image。
