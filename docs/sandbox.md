# 沙盒：每個 session 一個 microVM

> 狀態：已實作，程式在 [plugins/workspace](../plugins/workspace)。這是目前採用的做法；沒有 KVM 的主機才用 Deno + Pyodide 備案。協定見 [protocol.md](protocol.md)。

## 結論

每個 session 一台 KVM microVM，使用 microsandbox 0.8.4（libkrun）。全部 VM 跑在同一個 sandbox container 裡；core 透過 MCP 呼叫 `workspace.run`、`workspace.import`、`workspace.export` 與 `workspace.view`，不需要認識 microVM。

- Agent loop、LLM 金鑰、權限、核准和事件紀錄都在 core。VM 只執行模型給的指令。
- 一個 session 一台 VM。`/work` 在呼叫之間、VM 閒置關閉後、container 重啟後都還在。
- VM 沒有網路，也讀不到 server 的環境變數、檔案或別的 VM。
- 閒置 10 分鐘停止 VM；7 天沒有使用就刪除 VM 和 `/work`。
- 同時最多 4 台 VM；超過時關掉最久沒用的閒置 VM。
- 指令是 shell，不是只有 Python。VM 才是邊界，把語言限制成 Python 不會更安全。

## 為什麼是 microVM

要的是完整的 Linux：shell、Python、套件、git。Pyodide（WASM）做不到這些；Landlock 這類行程沙盒則要自己補檔案和網路規則，先前的測試還看到 Landlock 沒擋住 UDP。

microVM 用 KVM 當邊界，可以跑完整的 Linux，也可以用 `Network.none()` 明確斷網。代價是需要 `/dev/kvm`，而且 microsandbox 還是 beta。

## 架構

```text
core ── MCP/HTTP ──> server.py ──> session A 的 microVM  (/work)
                         └────────> session B 的 microVM  (/work)

一個 container，內含 server 與所有 microVM；container 需要 /dev/kvm。
```

| 檔案（在 `plugins/workspace/`） | 內容 |
|---|---|
| `server.py` | FastMCP server 與 `/files` HTTP 暫存區，提供 `run`、`view`、`import`、`export` |
| `sandbox.py` | VM 的建立、執行、檔案傳輸、看圖與生命週期；唯一使用 microsandbox SDK 的地方 |
| `files.py` | `$MSB_HOME/files` 暫存區、配額預留、原子寫入、檔名清理與過期清除 |
| `guest/Dockerfile`、`guest/ws-run` | VM 裡的系統與指令包裝 |
| `Dockerfile`、`build.sh` | server image，裡面帶著 guest image 檔 |
| `test_workspace.py` | 用真的 microVM 跑的測試 |
| `test_e2e.py` | 真的 core、假的 LLM 和真的 container 一起測 |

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
| 單檔上限 | 100 MiB | 拒絕（HTTP 413 / 工具錯誤） |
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
- **需要 `/dev/kvm`。** 沒有 KVM 的 CI 跑不了測試；k8s 上怎麼提供 `/dev/kvm` 還沒處理。
- **VM 裡沒有網路，所以不能下載套件。** 可用的套件就是 guest image 裡固定的那些。

## 沒有 KVM 的備案：Deno + Pyodide

沒有 `/dev/kvm` 時，microVM 不能跑。備案是每次執行開一個 Deno 行程，裡面載入 Pyodide（WASM）。它只能執行 Python，沒有 shell、git，也不能執行一般的 Linux 程式。

範例在 [examples/python-sandbox](../examples/python-sandbox)。它目前是獨立的 runner（`build.ts`、`run.ts`），還沒有接成 MCP server；要用的話得另外包一層。

- 套件寫在 `packages.txt`，建 image 時下載並固定版本，執行時從本機載入，不需要網路。
- Pyodide 內建 300 多個套件，包含 numpy、scikit-learn、statsmodels、pyarrow、polars、duckdb。
- 其他套件必須是純 Python。含 C 或 Rust 的套件（例如 `psycopg2-binary`）會在 build 時失敗。
- `torch`、`prophet` 不在內建清單。
- 只載入程式有 `import` 的套件。

先前量到的記憶體（不含資料）：

| 載入 | 記憶體 |
|---|---|
| 只有 Python | 約 120 MB |
| pandas | 約 340 MB |
| pandas、scipy、matplotlib | 約 590 MB |

## 還沒做

- 開放網路；需要的話要另外的 proxy，網域允許清單擋不住有心人。
- k8s 上的 `/dev/kvm` device plugin。
- 升級 microsandbox 到 0.9 之後的版本；到時要重新評估額外的隔離和目前的 container 設定。
