# zk-lab：ZooKeeper 容錯與選舉實驗

部署 3 台 ZooKeeper server（Docker），強制中斷 Leader，觀察選舉、ZAB 歷史同步與寫入恢復，並稽核「已確認的寫入沒有遺失」。

> **拓樸說明**：目前的 `configs/docker.json` 是 **一台實體主機上的 3 個 container**。跑的是真實的 ZooKeeper 與 ZAB，但只有一個主機故障域，報告中不能說成三台機器。

## 需求

- Docker Desktop（或 Linux 上的 Docker Engine）
- [uv](https://docs.astral.sh/uv/)（會自動建立 Python 3.12 虛擬環境並安裝 `kazoo`）

## 快速開始

```powershell
docker compose up -d                       # 啟動 zk1~zk3
uv sync --python 3.12                      # 第一次：建立 .venv
uv run python -m src status                # 看角色與健康狀態
uv run python -m src run e2                # 主實驗：殺 Leader
uv run python -m src run e2 --trials 5     # 正式量測：連跑 5 次
```

結束代碼：`0` PASS、`1` FAIL、`2` INCONCLUSIVE、`3` 環境／程式錯誤。

## Web 控制台（Flask）

```powershell
uv run python -m src.webui                 # 開 http://127.0.0.1:5000
```

- 每秒顯示三台的角色、ZAB 階段、zxid、PID，以及最近 90 秒的角色時間軸（伺服器端取樣，重新整理頁面不會消失）。
- 按鈕執行 E0–E3：在背景執行緒跑，和 CLI 共用 `src/runner.py` 的 `run_trial()`，結果同樣寫進 `runs/<run_id>/`；執行中即時顯示事件紀錄與各 writer 的成功／不明筆數，結束後列出所有檢查與指標。
- 手動操作：對單台 SIGKILL、用原資料重新啟動、「殺掉目前的 Leader」（按下時才即時查詢 Leader）。
- 防呆：同時只跑一個實驗；實驗進行中手動操作會被拒絕（HTTP 409）。只綁 `127.0.0.1`，因為這個頁面可以 kill 容器。

## 實驗

| 指令 | 內容 |
|---|---|
| `run e0` | 正常基線：3/3 健康，5 ops/s 寫 10 秒，稽核三台資料 |
| `run e1` | SIGKILL 一台 Follower，持續寫入，稽核存活兩台，再做 E4 |
| `run e2` | **SIGKILL 目前的 Leader**（主題），量測恢復時間，稽核存活兩台，再做 E4 |
| `run e3` | SIGKILL 兩台（失去多數派），對剩下那台送寫入 15 秒，確認沒有任何寫入成功，再恢復 |
| （E4） | 包含在 E1/E2/E3 結尾：用原本的資料重啟被殺的節點，確認重新加入、可繼續寫入、三台資料一致 |

## 程式結構

| 檔案 | 職責 |
|---|---|
| `docker-compose.yml` | 3 個 ZK container，`restart: "no"`、固定 IP、各自的 volume |
| `configs/docker.json` | inventory：節點、port、速率、逾時等設定 |
| `src/__main__.py` | 命令列入口（`python -m src ...`） |
| `src/runner.py` | `run_trial()`：跑一次實驗、出錯時緊急復原並寫出結果（CLI 與 Web 共用） |
| `src/webui/` | Flask 控制台：`app.py`（API 與背景取樣）、`templates/index.html`、`static/app.js`、`static/style.css` |
| `report/` | 報告簡報（含課程講義對照、實作細節、真實事故） |
| `src/backend.py` | DockerBackend：確認 PID 1 是 QuorumPeerMain、核對身分後才 SIGKILL、重啟 |
| `src/collector.py` | 每 250 ms 平行查詢各節點 AdminServer 的 `zabstate`／`leader` |
| `src/workload.py` | Writer：不可變的 create-only 紀錄，每筆操作有明確狀態機（API_OK／UNKNOWN／NOT_SENT／RECONCILED_PRESENT／CONFLICT） |
| `src/audit.py` | 每台各用一個只連該節點的 client，先寫 barrier 作 freshness fence，再讀全部資料，檢查不變量 |
| `src/scenarios/base.py` | 共用流程：preflight、writer、故障注入、E4 重新加入、稽核、輸出結果 |
| `src/scenarios/baseline.py` | E0 正常基線 |
| `src/scenarios/failover.py` | E1 殺 Follower、E2 殺 Leader（共用同一段單點故障流程） |
| `src/scenarios/quorum_loss.py` | E3 失去多數派 |

## 每次實驗的輸出 `runs/<run_id>/`

| 檔案 | 內容 |
|---|---|
| `summary.json` | 結果、各項檢查、指標、每台節點的角色／ZAB 階段時間線、ZAB 相關 log 摘錄 |
| `manifest.json` | image 版本、`zoo.cfg`、Python／kazoo 版本、inventory |
| `history.jsonl` | 每一次 create 嘗試與結果、client session 狀態 |
| `admin.jsonl` | AdminServer 每次輪詢的原始觀測 |
| `events.jsonl` | 實驗時間點（`t_signal_sent`、`t_role_seen`...） |
| `audit-*.json` | 每台節點讀到的資料集（hash、czxid）與判定 |
| `ops.json` | 每個 logical op 的最終狀態 |
| `logs/zkN.log` | 本次實驗期間各節點的完整 log |

## 指標的解讀

所有時間都用 controller 的 `time.perf_counter_ns()`（單調、高解析度）計算，不相減不同機器的 wall-clock。

- `signal_to_*`：從送出 `docker kill` 起算。
- `dead_to_*`：從 `docker inspect` 確認 container 已停止起算。Docker CLI 在 Windows 上約需 0.6 秒，**選舉常在「確認死亡」之前就已完成**，所以 `dead_to_fresh_ok` 可能非常小。報告建議以 `signal_to_*` 為主。
- `t_stable_ok`：probe 以 2 ops/s 寫入，取連續 3 筆新寫入成功的第 3 筆時間，因此有約 0.5 秒的量化誤差。
- 選舉本身的耗時可直接看 log：`LEADER ELECTION TOOK - xxx MS`（收錄在 `summary.json` 的 `zab_log_lines`）。

## 手動操作（現場展示用）

```powershell
1..3 | ForEach-Object { "zk$_ : " + (docker exec zk$_ zkServer.sh status 2>&1 | Select-String Mode) }
docker kill zk2                 # 換成目前的 Leader
docker compose start zk2        # 保留資料重新加入
docker compose down -v          # 清空全部資料重新開始
```
