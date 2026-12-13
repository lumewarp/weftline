# Workspace：讓 agent 執行程式

Agent 用 workspace 執行程式、處理檔案和看圖。有兩種，都是獨立的 MCP server，core 不需要認識沙盒。這份講怎麼用；隔離的做法、邊界與已知限制見 [sandbox.md](sandbox.md)。

## 選哪一個

| | `workspace` | `workspace-slim` |
|---|---|---|
| 主機需要 | `/dev/kvm` | Landlock（kernel 5.13 以上） |
| 隔離方式 | 每個 session 一台 KVM microVM | 每次執行一個行程：Deno 權限、Landlock、seccomp |
| 隔離強度 | 較強 | 較弱，和主機共用 kernel |
| 能跑什麼 | shell、Python 3.12、git、ripgrep | 只有 Python 3.14（Pyodide） |
| 背景行程 | 可以活到 VM 停止 | 不能 |
| Port | 8001 | 8003 |
| 範例 agent | `assistant` | `assistant-slim` |

有 `/dev/kvm` 就用 `workspace`，沒有才用 `workspace-slim`。兩者都有 pandas、scipy、matplotlib 與 tabulate，都沒有網路，不能另外安裝套件。

同一個 agent 只給一種：兩邊各有自己的 `/work`，模型分不出檔案在哪一邊。

## 工具

| 工具 | 用途 |
|---|---|
| `run` | 執行 shell 指令（`workspace`）或 Python（`workspace-slim`） |
| `view` | 讓模型看 `/work` 裡的圖片 |
| `import` | 把上傳的檔案放進 `/work`；需要設定 `WORKSPACE_FILES_TOKEN` |
| `export` | 把 `/work` 的檔案交給使用者；需要設定 `WORKSPACE_FILES_TOKEN` |

範例設定已經把四個工具都給了對應的 agent。`session_id` 由 core 填入，模型不能改。

模型要支援看圖，`view` 才有用：把 `examples/config/rosetta.yaml` 裡 `models.main` 的 `vision: true` 取消註解。

## 建置

需要 Docker，建置時要有網路；啟動後不需要 registry。

```bash
./plugins/workspace/build.sh
```

```bash
./plugins/workspace-slim/build.sh
```

- `workspace` 會建 guest image（VM 裡的 Linux）和 server image，後者把前者包在裡面。Guest 換版後第一次啟動要載入，約 9 秒。
- `workspace-slim` 會下載固定版本的 Pyodide 與套件，預先編譯後放進 image，約 547 MB。

## Token

兩種 workspace 讀同樣的環境變數，共用 `.env` 裡的值：

| 變數 | 作用 | 沒有設定時 |
|---|---|---|
| `WORKSPACE_TOKEN` | 保護 MCP 端點；core 和 server 要用同一個值 | 能連到 port 的人都能呼叫工具 |
| `WORKSPACE_FILES_TOKEN` | 保護 `/files`，並開啟 `import`、`export` 與 CLI 的 `/upload`、`/download` | 只有 `run` 和 `view` |

兩把不能相同，否則 server 拒絕啟動；也不能互相代替。`.env` 已經有就直接沿用，不要再加一次。還沒有的話：

```bash
echo "WORKSPACE_TOKEN=$(openssl rand -hex 24)" >> .env
echo "WORKSPACE_FILES_TOKEN=$(openssl rand -hex 24)" >> .env
set -a; source .env; set +a
```

改完要重啟 container 和 core。

Server 信任每個請求裡的 `session_id`：誰能呼叫工具，就能用任何 session 的 `/work`。所以範例只綁 `127.0.0.1`。Token 只是 bearer header，沒有 TLS；跨主機時要放在 TLS proxy 後面。

## 啟動

先載入 `.env`。Workspace 可以比 core 早或晚啟動，core 會自己重連；沒有啟動時 core 照常運作，只是少了這些工具。

`workspace`：

```bash
docker run -d --rm --name rosetta-workspace \
  --device /dev/kvm --group-add "$(stat -c %g /dev/kvm)" \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp:rw,size=64m --tmpfs /run:rw,size=16m \
  --memory 5g --memory-swap 5g --pids-limit 512 --cpus 4 \
  -v rosetta-workspace-msb:/msb \
  -e WORKSPACE_TOKEN -e WORKSPACE_FILES_TOKEN \
  -p 127.0.0.1:8001:8001 \
  rosetta-workspace
```

`workspace-slim`：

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

用 `docker logs` 確認。成功時分別有這一行；沒有 `WORKSPACE_FILES_TOKEN` 時結尾是 `files=disabled`：

```text
workspace server: http://0.0.0.0:8001/mcp image=... files=enabled
workspace-slim server: http://0.0.0.0:8003/mcp data_dir=/data files=enabled
```

少了 `/dev/kvm` 或 Landlock 時，server 會印出 `workspace startup error: ...` 或 `workspace-slim startup error: ...` 並結束，不會降級執行。

- **Volume 保存 `/work`。** `/msb` 和 `/data` 在 container 重啟後還在；刪掉 volume 就清空全部。一個 volume 只能給一個 server 用。
- **用 `docker stop` 停止。** Server 會先收好執行中的工作。`docker kill` 或 `docker rm -f` 直接中斷，最後幾秒寫的檔案可能遺失。
- **`--group-add` 帶入 `/dev/kvm` 的群組**，不需要把使用者加入 `kvm`。雲端主機要支援巢狀虛擬化。
- `--read-only`、`--cap-drop ALL` 和 `no-new-privileges` 是刻意收緊，不要拿掉。

## 檔案進出

檔案先放在 server 的暫存區，再由模型用 `import` 和 `export` 搬進搬出 `/work`。

### 用 CLI

```bash
uv run plugins/cli/cli_chat.py --agent assistant
```

CLI 預設連 8001。用 `workspace-slim` 時要改網址：

```bash
WORKSPACE_URL=http://127.0.0.1:8003 uv run plugins/cli/cli_chat.py --agent assistant-slim
```

- `/upload <檔案>`：上傳，並附在下一則訊息。模型會看到 `Attached file: file_… (名稱, 大小)`，再自行 `import`。
- `/download <ID> [存檔位置]`：下載。省略位置時存到目前資料夾，不會覆蓋既有檔案。模型 `export` 之後，CLI 會印出對應的指令。

CLI 一次只連一個 workspace，檔案 ID 也只在上傳的那個 server 有效。

### 用 HTTP

`workspace-slim` 的 port 是 8003：

```bash
# 上傳，回傳 { "id", "name", "size", "expires_at" }
curl --fail-with-body "http://127.0.0.1:8001/files?name=cpu.csv" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN" \
  --data-binary @cpu.csv

# 下載
curl --fail -o cpu.csv "http://127.0.0.1:8001/files/<FILE_ID>" \
  -H "Authorization: Bearer $WORKSPACE_FILES_TOKEN"
```

## 生命週期

| 事件 | `workspace` | `workspace-slim` |
|---|---|---|
| 第一次呼叫 | 建立 VM，約 0.9 秒；回覆會註明是新的 | 建立 `/work`；回覆會註明是新的 |
| 後續呼叫 | VM 開著約 0.05 秒，已停止約 0.8 秒 | 每次都是新的行程，約 1.5 秒；Python 變數不留 |
| 閒置 10 分鐘 | 停止 VM，`/work` 保留 | 不適用 |
| 7 天沒有使用 | 刪除 VM 和 `/work` | 刪除 `/work` |
| 同時超過 4 個 | 關掉最久沒用的閒置 VM；都在忙時最多等 30 秒 | 排隊，最多等 30 秒 |
| 同一個 session 有重疊呼叫 | 新的先停掉舊的，因為 core 已經放棄舊的 | 相同 |
| 逾時或被取消 | 先溫和停止 VM；3 秒沒停才強制關，最後幾秒寫的檔案可能遺失，回覆會說明 | 終止行程，檔案保留 |
| Container 重啟 | `/work` 還在 | `/work` 還在 |

`workspace` 的指令結束就回覆，不會等背景行程。背景行程占滿 VM、新指令啟動不了時，VM 會停止並回報原因，檔案保留。VM 停不下來時會保留名額並定時重試，這段期間同一個 session 的呼叫會請模型稍後再試。

## 上限與環境變數

環境變數在 `docker run` 用 `-e` 傳入。兩種共用的：

| 項目 | 預設 | 環境變數 | 超過時 |
|---|---|---|---|
| 執行時間 | 60 秒，模型最多要求 300 秒 | `WORKSPACE_DEFAULT_TIMEOUT_SECONDS`、`WORKSPACE_MAX_TIMEOUT_SECONDS` | 停止，回報逾時 |
| 排隊 | 30 秒 | `WORKSPACE_SLOT_WAIT_SECONDS` | 回報忙碌 |
| stdout / stderr | 32 KiB / 8 KiB | `WORKSPACE_STDOUT_CAP_BYTES`、`WORKSPACE_STDERR_CAP_BYTES` | 截斷，程式繼續 |
| 輸出總量 | 50 MiB | `WORKSPACE_TOTAL_OUTPUT_CAP_BYTES` | 停止 |
| `import` / `export` | 120 秒 | `WORKSPACE_FILE_TIMEOUT_SECONDS` | 停止，回報逾時 |
| `view` | `workspace` 30 秒，slim 60 秒 | `WORKSPACE_VIEW_TIMEOUT_SECONDS` | 停止，回報逾時 |
| `view` 圖片 | 長邊 1568 px、5 MiB | 固定 | 自動縮圖，重編為 PNG 或 JPEG |
| 保留 `/work` | 7 天沒有使用 | `WORKSPACE_EXPIRE_SECONDS` | 刪除 |
| 暫存區單檔 | 100 MiB | `WORKSPACE_FILES_MAX_BYTES` | 拒絕（413） |
| 暫存區總量 | 5 GiB | `WORKSPACE_FILES_TOTAL_BYTES` | 拒絕新檔案（507），不提早刪舊檔 |
| 暫存檔保留 | 7 天 | `WORKSPACE_FILES_EXPIRE_SECONDS` | 刪除（404） |
| 上傳停頓 | 30 秒 | `WORKSPACE_FILES_STALL_SECONDS` | 中止（408） |

只有 `workspace`：

| 項目 | 預設 | 環境變數 | 超過時 |
|---|---|---|---|
| 同時開著的 VM | 4 台 | `WORKSPACE_MAX_VMS` | 關掉閒置的或排隊 |
| VM 記憶體 | 1 GiB | `WORKSPACE_MEMORY_MIB` | VM 裡的程式被終止 |
| VM CPU | 1 | `WORKSPACE_VCPUS` | 變慢 |
| VM 磁碟 | 2 GiB | `WORKSPACE_DISK_MIB` | 寫入失敗 |
| 閒置停止 | 10 分鐘 | `WORKSPACE_IDLE_SECONDS` | 停止 VM，檔案保留 |

只有 `workspace-slim`：

| 項目 | 預設 | 環境變數 | 超過時 |
|---|---|---|---|
| 同時執行 | 4 個 | `WORKSPACE_MAX_PROCESSES` | 排隊 |
| Python 記憶體 | 768 MiB | `WORKSPACE_PYTHON_MEMORY_MIB` | Python 得到 `MemoryError` |
| 行程記憶體 | 1 GiB | `WORKSPACE_PROCESS_MEMORY_MIB` | 終止 |
| `/work` 大小 | 1 GiB | `WORKSPACE_SESSION_MAX_BYTES` | 終止，檔案保留；之後只能刪檔，直到低於上限 |
| `/work` 檔案數 | 10,000 | `WORKSPACE_SESSION_MAX_FILES` | 終止，檔案保留 |
| 單一檔案 | 256 MiB | 固定 | 終止，回報原因 |
| 執行緒 | 64 個 | 固定 | 終止 |

調高執行時間時，`rosetta.yaml` 裡工具的 `timeout` 要一起調高。它要大於「執行時間加排隊時間」，所以範例的 `run` 是 330 秒。Container 的 5 GiB 記憶體和 4 CPU 是 docker 參數，調高上限或同時執行數時也要一起調。

## 手動測試

先照 [README](../README.md#快速開始) 啟動 core 和 chat。用 `workspace-slim` 時，chat 要像上面那樣加上 `WORKSPACE_URL` 和 `--agent assistant-slim`。

1. **執行程式**：輸入「用 Python 算 1 到 100 的平方和」。預期模型呼叫 `run`，回覆包含 `338350`。
2. **保留檔案**：輸入「在 /work/hello.txt 寫入 hello，然後印出來」，再輸入「讀取 /work/hello.txt」。預期第二次還讀得到。
3. **Session 分開**：另開一個 chat，加上 `--session other`，輸入「讀取 /work/hello.txt」。預期回報檔案不存在。
4. **重啟後還在**：對 container 執行 `docker restart`，等 log 再次出現 server 那一行，回到原本的 session 再讀一次。預期檔案還在。
5. **檔案進出**：需要先啟動 [skills](skills-and-context.md)。輸入下面兩行，預期最後印出 `/download <ID>`，下載後是一張 PNG：

   ```text
   /upload /tmp/cpu.csv
   用 cpu-report 畫圖並給我 PNG
   ```

6. **逾時**：輸入「用 timeout_seconds=5 執行一個無限迴圈」。預期 5 秒後回報逾時，檔案保留，其他 session 不受影響。

自動測試見 [testing.md](testing.md#沙盒)。
