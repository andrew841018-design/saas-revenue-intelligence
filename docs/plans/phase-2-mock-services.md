# 階段 2 計畫：Mock Services（simulator＋4 個 mock）

- 狀態：已批准（Andrew 2026-12-31「你可以開始開發了」），已實作
- branch：`phase-2-mock-services`（從合併階段 1 之後的 `main` 開）
- 依據：DESIGN §5、§20 第 2 列；SPEC §2、§4、§5、§6、§13

## 目標與驗收（PR 裡附證據）

1. 4 個 mock 容器各自 `/health` 正常，可單獨啟停。
2. 同 seed 跑兩次 `history`，四張表逐筆相同（比對雜湊）。
3. 24 個月資料量不低於規格初始目標：users ≥ 10,000、subscriptions ≥ 12,000、payments ≥ 30,000、product_events ≥ 200,000。
4. 外鍵完整：每筆訂閱、付款、事件都對得到 user；退款都對得到原扣款，且不超額。
5. 商業規則測試全過（見測試情境）。

## 開工先確認

- 用官方文件確認並鎖定版本：Python、Postgres 映像、FastAPI、uvicorn、psycopg 3、pytest、ruff、mypy。
- 套件管理：pip＋固定版本的 `requirements.txt`（不另外引入 uv、poetry）。本機 venv 建在外接硬碟。

## 要動的檔

| 檔案 | 內容 |
|---|---|
| `infrastructure/docker/postgres/init.sql` | 只建本階段用到的：database `mocks`、帳號 `mocks_app`（其餘在階段 3、4 加） |
| `docker-compose.yml` | `core` profile 的 postgres、4 個 mock、simulator；127.0.0.1 連接埠、記憶體上限、healthcheck、volume 在 `DATA_ROOT` |
| `.env.example` | 本階段用到的變數 |
| `Makefile` | `check-drive`、`up`、`down`、`test`、`lint` |
| `pyproject.toml` | ruff（含 `T20` 禁 print）、mypy、pytest（`integration` marker） |
| `requirements-dev.txt` | pytest、ruff、mypy |
| `dbt/seeds/plans.csv` | 方案價目（SPEC §8.3）；simulator 讀同一份 |
| `simulator/` | `Dockerfile`、`requirements.txt`、`simulator/__main__.py`（指令）、`config.py`（環境變數）、`ddl.sql`、`rules.py`（狀態機與金額規則，純函式）、`engine.py`（逐日模擬與批次寫入）、`tests/` |
| `mock-services/` | `Dockerfile`、`requirements.txt`、`mock_services/app.py`（依 `SERVICE` 掛端點）、`resources.py`（SPEC §5.1 對照表）、`pagination.py`（cursor 與查詢）、`faults.py`、`tests/` |
| `docs/SPEC.md` | 本階段涵蓋的章節改成〔已實作〕，必要時修正細節；變更紀錄 |

預估：程式約 1,000–1,300 行（不含測試）。

## 本階段的設計決定（請一併批准）

1. **一個通用端點處理器**：5 個資料端點共用同一段程式，差別只在 SPEC §5.1 的對照表（表名、增量欄位、id 欄位），程式量最少。
2. **整合測試用 compose 的 Postgres**，每次測試開一個暫時的 database、跑完刪掉；不引入 testcontainers。
3. **simulator 以「天」為單位批次寫入**，同一天在同一個 transaction；記憶體控制在 256 MB 內。
4. **防止重複執行**：`history` 遇到非空表就拒絕；`live` 用 Postgres advisory lock，避免兩個 simulator 同時寫。
5. 產品事件密度若讓生成太慢或量太大，在 SPEC §6.3 範圍內調參數，並在 PR 說明。

## 測試情境清單

| 類別 | 情境 |
|---|---|
| 正常 | 訂閱 → 每期扣款 → 續期；年繳金額 = 月費 × 10；mock 分頁拉完全部資料 |
| 狀態機 | 預約取消到週期結束才 `canceled`、之後不再扣款；扣款失敗 → `past_due` → 3 天後重試 → 成功 `recovered`／3 次失敗 `canceled`；方案變更只在續約時生效；流失後再訂閱是新的 subscription |
| 付款 | `pending` 1–3 天後處理；退款指向原扣款、全額或 50%、累計不超過原扣款 |
| 產品事件 | 只在最近 90 天；延遲事件 `received_at` 晚 1–5 天；約 15% 客戶最近 30 天活躍度減半 |
| 邊界 | 空表回 `data: []`、`next_cursor: null`；`limit` 1 與 1000；`since` = `until` 回空；月底續約（1/31 → 2/28；2028 年 2/29）；同一時間戳多筆時 cursor 不漏不重 |
| 錯誤 | 資料庫連不到 → `/health` 503；`since`、`cursor` 格式錯 → 422；`limit` 超出範圍 → 422 |
| 重跑與並行 | 同 seed 兩次結果相同；`live` 同一天重跑不產生重複；兩個 `live` 同時跑只有一個在寫 |
| 不受信任的輸入 | `since`、`until`、`cursor` 放 SQL 注入字串 → 422，資料庫不受影響（參數化查詢） |
| 故障注入 | 每個 `FAULT_*` 的效果與預設關閉 |
| 既有呼叫端 | 無（全新程式）。下游 ingestion（階段 3）只依 SPEC §5 的契約 |

## 風險判定：高風險

| 條件 | 是／否 |
|---|---|
| 1 家人回覆或推播 | 否 |
| 2 部署腳本、hook、排程 | 否（compose 只在本機開發用） |
| 3 正式 DB 遷移或刪除 | 否（全新的模擬資料庫） |
| 4 新的外部輸入入口 | **是**：新的 HTTP API 接受查詢參數並組 SQL |
| 5 不可逆操作 | 否 |
| 6 ≥ 300 行 | **是**：約 1,000–1,300 行 |
| 7 自我迭代 | 否 |

所以要做破壞檢查：把分頁條件、狀態機的取消判斷、退款上限各改壞一次，確認有測試失敗。

## 記憶體

本階段只開 postgres（768 MB）＋4 個 mock（各 128 MB）＋simulator（256 MB），合計約 1.5 GB。

## 不在本階段

ingestion、warehouse、dbt、Airflow、backend、frontend、監控、CI（CI 在階段 10；本階段先有本機的 `make lint`、`make test`）。
