# SaaS Revenue Intelligence Platform — 實作規格（SPEC）

> 這份是「程式長什麼樣」的唯一依據：database、schema、table、欄位、API、DAG、設定、檔案位置都寫到可以直接照著實作的程度。
> 設計理由與取捨在 `docs/DESIGN.html`；這裡只寫結論。
>
> **同步規則**：改到本文件涵蓋的任何東西（schema、欄位、API、DAG、設定、連接埠、檔案位置），必須在同一個 PR 更新本文件並在最後的「變更紀錄」加一行；CI 會檢查（§14.3）。
>
> **狀態標記**：每節標題後的 `〔設計〕` 表示還沒有程式；實作後改成 `〔已實作：<程式路徑>〕`。

- 版本：v0.1（2026-12-31，依 DESIGN v0.2）
- 涵蓋：全部 12 個階段要用到的介面與資料定義

---

## 目錄

1. 共通約定
2. 設定與環境變數
3. Postgres：database、帳號、權限
4. `mocks` database（上游系統）
5. Mock services API
6. Simulator（資料生成器）
7. Ingestion 與 bronze
8. dbt：專案設定、seed、silver、gold、測試
9. Airflow DAG
10. Backend API
11. Frontend
12. 監控
13. 部署：compose、連接埠、記憶體、檔案位置、Makefile
14. CI/CD
15. 測試清單
16. 變更紀錄

---

## 1. 共通約定 〔設計〕

| 項目 | 約定 |
|---|---|
| 時間 | 一律 `timestamptz`，存 UTC；API 輸出 ISO 8601 帶 `Z`；「月份」一律是 UTC 月份，型別 `date`，值為該月 1 日 |
| 金額 | 一律 USD；資料庫 `numeric(12,2)`（計算出的 MRR 不先四捨五入，型別 `numeric`）；API 輸出數字（JSON number），四捨五入到小數 2 位 |
| ID | 文字，前綴＋補零：`usr_0000001`、`sub_0000001`、`sev_0000001`、`pay_0000001`、`evt_00000001` |
| 列舉值 | 全小寫英文，底線分隔；資料庫用 `check` 限制 |
| 命名 | 表與欄位 snake_case；同一概念全專案同名（例如 `user_id` 從上游到 API 都叫 `user_id`；網站上「客戶 ID」就是 `user_id`） |
| Logging | Python 一律 `logging`，禁止 `print`（ruff `T20` 擋）。每個程式進入點呼叫 `logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s %(message)s")`，時間 UTC。前端禁止 `console.*`（ESLint `no-console: error`） |
| 秘密 | 只放 `.env`（不進 git）；`.env.example` 列出所有變數但值為空或範例 |
| 外部連線 | 執行期間不連任何外部網站（離線展示要求） |

---

## 2. 設定與環境變數 〔設計〕

`.env.example`（全部變數；沒寫預設值的必填）：

| 變數 | 預設 | 用在 | 說明 |
|---|---|---|---|
| `DATA_ROOT` | `/Volumes/WD_BLACK/saas-revenue-intelligence/data` | compose | 所有 volume 的根目錄（外接硬碟） |
| `POSTGRES_PASSWORD` | — | postgres | 超級使用者密碼，只給初始化用 |
| `MOCKS_APP_PASSWORD` | — | simulator、mock services | 帳號 `mocks_app` |
| `PIPELINE_PASSWORD` | — | airflow（ingestion、dbt） | 帳號 `pipeline` |
| `API_READER_PASSWORD` | — | backend | 帳號 `api_reader` |
| `AIRFLOW_DB_PASSWORD` | — | airflow | 帳號 `airflow` |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | — | minio、airflow | MinIO 帳密 |
| `AIRFLOW_ADMIN_PASSWORD` | — | airflow | UI 管理者 |
| `AIRFLOW_VIEWER_PASSWORD` | — | airflow、backend | backend 讀 REST API 用的唯讀帳號 `viewer` |
| `PIPELINE_START` | 部署當天 `YYYY-MM-DD` | airflow | `revenue_pipeline` 的 `start_date` |
| `INGEST_OVERLAP_HOURS` | `2` | ingestion | 時間窗往回重疊的小時數 |
| `SIM_SEED` | `42` | simulator | 亂數種子 |
| `SIM_HISTORY_MONTHS` | `24` | simulator | 歷史月數 |
| `SIM_*` 其餘 | 見 §6.3 | simulator | 業務參數 |
| `SIM_PLANS_CSV` | `dbt/seeds/plans.csv` | simulator | 方案價目檔；compose 內固定為 `/plans/plans.csv`（唯讀掛載同一份 seed），不放 `.env` |
| `FAULT_*` | 見 §5.4 | mock services | 故障注入機率，預設全 0 |
| `LOG_LEVEL` | `INFO` | 全部 Python | |
| `NEXT_PUBLIC_DATA_MODE` | `live` | frontend | `live` 或 `snapshot` |

---

## 3. Postgres：database、帳號、權限 〔設計〕

一個 Postgres 容器，初始化腳本 `infrastructure/docker/postgres/init.sh`（shell，才能從環境變數讀密碼；用 psql 變數帶入，不寫進 log）只做兩件事：建 database、建帳號（dbt 不能建帳號）。**授權不寫在這裡**（warehouse 的授權全在 dbt，§8.1）。

| database | 擁有者 | 內容 |
|---|---|---|
| `mocks` | `mocks_app` | 上游系統資料（§4）；schema 由 simulator 建立 |
| `warehouse` | `pipeline` | bronze（Alembic 建）、silver、gold、audit（dbt 建） |
| `airflow` | `airflow` | Airflow 中繼資料（Airflow 自己管） |

| 帳號 | 登入 | 權限來源 | 可以做 |
|---|---|---|---|
| `mocks_app` | 是 | 擁有 `mocks` | 讀寫 mocks 全部 |
| `pipeline` | 是 | 擁有 `warehouse` | 建表、讀寫 bronze／silver／gold／audit |
| `api_reader` | 是 | dbt `grants`＋`on-run-end` | 只能 `select` gold；silver、bronze、audit 沒有任何權限 |
| `airflow` | 是 | 擁有 `airflow` | Airflow 自用 |

連線 DSN（容器內）：`postgresql://<帳號>:<密碼>@postgres:5432/<database>`。

---

## 4. `mocks` database（上游系統） 〔已實作：simulator/simulator/ddl.sql〕

simulator 啟動時以 `CREATE SCHEMA/TABLE IF NOT EXISTS` 建立（檔案 `simulator/simulator/ddl.sql`）。mocks 是模擬的外部系統，不屬於我們的 migration 範圍。

### 4.1 `user_service.users`

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `user_id` | text | PK | `usr_0000001` |
| `email` | text | not null, unique | `user0000001@example.test` |
| `signup_date` | date | not null | 註冊日（UTC） |
| `country` | text | not null | ISO 3166-1 alpha-2（規格欄位；pipeline 不使用） |
| `acquisition_channel` | text | not null, in (`organic`,`paid_search`,`social`,`referral`,`partner`) | 規格欄位；pipeline 不使用 |
| `account_status` | text | not null, in (`active`,`closed`) | 規格欄位；v1 一律 `active`；pipeline 不使用 |
| `created_at` | timestamptz | not null | |
| `updated_at` | timestamptz | not null | 增量查詢用 |

索引：`(updated_at, user_id)`。

### 4.2 `subscription_service.subscriptions`（目前狀態，照規格提供，pipeline 不擷取）

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `subscription_id` | text | PK | `sub_0000001` |
| `user_id` | text | not null, FK users | |
| `plan_id` | text | not null, in (`starter`,`pro`,`business`,`enterprise`) | |
| `billing_cycle` | text | not null, in (`monthly`,`annual`) | |
| `subscription_status` | text | not null, in (`active`,`past_due`,`canceled`) | |
| `start_date` | date | not null | |
| `current_period_start` | timestamptz | not null | |
| `current_period_end` | timestamptz | not null | |
| `cancel_at_period_end` | boolean | not null, default false | 預約取消 |
| `canceled_at` | timestamptz | null | 實際終止時間 |
| `updated_at` | timestamptz | not null | |

### 4.3 `subscription_service.subscription_events`（只追加；pipeline 擷取這張）

每筆帶「事件發生後」的完整狀態，所以任一時間點的狀態＝該時間點前最後一筆事件。

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `event_id` | text | PK | `sev_0000001` |
| `subscription_id` | text | not null, FK subscriptions | |
| `user_id` | text | not null | |
| `event_type` | text | not null, in (`created`,`plan_changed`,`cancel_scheduled`,`past_due`,`recovered`,`canceled`) | |
| `plan_id` | text | not null | 事件後的方案 |
| `billing_cycle` | text | not null | 事件後的繳費週期 |
| `subscription_status` | text | not null | 事件後的狀態 |
| `effective_at` | timestamptz | not null | 業務上生效的時間 |
| `received_at` | timestamptz | not null | 上游記錄到的時間（≥ `effective_at`）；增量查詢用 |

索引：`(received_at, event_id)`。

### 4.4 `payment_service.payments`

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `payment_id` | text | PK | `pay_0000001` |
| `user_id` | text | not null | |
| `subscription_id` | text | not null | |
| `original_payment_id` | text | null, FK payments | 只有退款有值 |
| `transaction_type` | text | not null, in (`charge`,`refund`) | |
| `amount` | numeric(12,2) | not null, > 0 | 退款也存正數 |
| `currency` | text | not null, = `USD` | 規格欄位；pipeline 不使用 |
| `payment_status` | text | not null, in (`pending`,`succeeded`,`failed`) | |
| `payment_method` | text | not null, in (`card`,`bank_transfer`) | |
| `created_at` | timestamptz | not null | |
| `processed_at` | timestamptz | null | `pending` 時為 null |
| `updated_at` | timestamptz | not null | 狀態變更、歷史修正都會更新；增量查詢用 |

索引：`(updated_at, payment_id)`。規格的 `refunded_at` 不建（與退款紀錄重複，DESIGN §23）。

### 4.5 `product_event_service.product_events`

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `event_id` | text | PK | `evt_00000001` |
| `user_id` | text | not null | |
| `event_type` | text | not null, in (`login`,`feature_used`,`report_generated`,`project_created`,`export_data`) | |
| `event_timestamp` | timestamptz | not null | 使用者實際操作時間 |
| `session_id` | text | not null | |
| `properties` | jsonb | not null, default `{}` | 例：`{"feature":"dashboard"}` |
| `received_at` | timestamptz | not null | 上游收到的時間；延遲事件會比 `event_timestamp` 晚 1–5 天；增量查詢用 |

索引：`(received_at, event_id)`。

---

## 5. Mock services API 〔已實作：mock-services/〕

一份程式（`mock-services/`），4 個容器；環境變數 `SERVICE` 決定提供哪組端點，`MOCKS_DSN` 指定資料庫（兩者由 compose 設定，不放 `.env`）。只讀 `mocks` database（連線設為唯讀交易）。5 個資料端點共用一個處理器，差別只在 `mock_services/resources.py` 的對照表；表名、欄位名只從對照表來，查詢值一律參數化。

### 5.1 端點

| SERVICE | 端點 | 資料表 | 增量欄位 | id 欄位 |
|---|---|---|---|---|
| `users` | `GET /users` | 4.1 | `updated_at` | `user_id` |
| `subscriptions` | `GET /subscriptions` | 4.2 | `updated_at` | `subscription_id` |
| `subscriptions` | `GET /subscription-events` | 4.3 | `received_at` | `event_id` |
| `payments` | `GET /payments` | 4.4 | `updated_at` | `payment_id` |
| `product_events` | `GET /events` | 4.5 | `received_at` | `event_id` |
| 全部 | `GET /health` | — | — | — |

### 5.2 查詢參數（所有資料端點）

| 參數 | 型別 | 預設 | 說明 |
|---|---|---|---|
| `since` | ISO 8601，須帶時區（`Z` 或 `+08:00`） | 無（從頭） | 增量欄位 `>= since` |
| `until` | 同上 | 無（到最新） | 增量欄位 `< until` |
| `cursor` | 字串 | 無 | 上一頁回傳的 `next_cursor`；不透明字串（URL-safe base64 的 `<UTC 時間，6 位小數>Z|<id>`；id 須符合 `[a-z]+_[0-9]+`） |
| `limit` | int 1–1000 | 500 | 每頁筆數 |

排序固定為 `(增量欄位, id)` 遞增；翻頁條件 `(增量欄位, id) > (cursor 值)`，同一時間戳多筆也不漏不重。

參數錯誤（沒帶時區、只有日期、純數字、超出範圍、cursor 格式錯）一律 `422`，回應 FastAPI 的 `{"detail": …}`。參數驗證在故障注入之前。

### 5.3 回應

```json
{"data": [ {…一列，欄位＝§4 的表欄位…} ], "next_cursor": "…或 null"}
```

時間戳一律 UTC、6 位小數、結尾 `Z`（例如 `2026-01-01T00:00:00.000000Z`），讓 bronze 的 `payload_hash` 穩定；日期 `YYYY-MM-DD`；金額為 JSON 數字。

`GET /health` → `200 {"status":"ok"}`；連不到資料庫回 `503 {"status":"error"}`。

### 5.4 故障注入（環境變數，預設 0＝關閉）

| 變數 | 範圍 | 效果 |
|---|---|---|
| `FAULT_TIMEOUT_RATE` | 0–1，每次請求 | 先睡 `FAULT_TIMEOUT_SECONDS`（預設 35，超過 ingestion 的 30 秒逾時）再回應 |
| `FAULT_429_RATE` | 0–1，每次請求 | 回 `429`，標頭 `Retry-After: 5` |
| `FAULT_500_RATE` | 0–1，每次請求 | 回 `500` |
| `FAULT_DUPLICATE_RATE` | 0–1，每筆 | 同一筆在本頁重複出現一次 |
| `FAULT_MISSING_FIELD_RATE` | 0–1，每筆 | 隨機拿掉一個必要欄位（§7.4） |
| `FAULT_RENAME_FIELD` | `舊名:新名` 或空 | 所有回應把該欄位改名（模擬上游 schema 變更） |

規則：
- 只作用在資料端點，不影響 `/health`（否則 compose healthcheck 會跳動）。
- 每次請求依序擲：逾時 → 429 → 500；逾時後仍可能再回 429／500。
- 每筆依序：缺欄位 → 重複 → 改名；所以重複的那筆和原本相同。開重複時一頁最多 2 × `limit` 筆。
- `next_cursor` 用資料庫原始列計算，缺欄位或改名不影響翻頁。
- `/subscriptions` 不進 pipeline（§7.4 沒列），缺欄位從它的 NOT NULL 欄位挑。
- 變數值不合法時服務啟動即失敗。

---

## 6. Simulator（資料生成器） 〔已實作：simulator/〕

### 6.1 指令（`python -m simulator <command>`）

| 指令 | 作用 |
|---|---|
| `init` | 建 mocks 的 schema 與表（§4，可重複執行） |
| `history [--end <ISO 時間>]` | 從 `--end`（預設現在）往前 `SIM_HISTORY_MONTHS` 個月的 UTC 午夜開始，逐小時模擬到最後一個完整小時；表內已有資料就拒絕執行（避免重複） |
| `live` | 每 60 秒從資料表重建狀態，把每個已結束的小時模擬完（資料最多落後現在 1 小時） |
| （不帶指令） | 容器預設：`init` → 表空才 `history` → `live`（寫在 Python 裡，因為 shell 的 `&&` 在重啟時會被 history 的拒絕擋住） |
| `correct-payment --payment-id <id> --amount <金額>` | 修改一筆過去的付款金額並更新 `updated_at`（Historical Correction 演練） |
| `e2e-scenario` | 立刻建立 1 個使用者 → 訂閱 → 成功扣款，log 建立的 id；E2E 測試用 |

同時只能有一個寫入者：所有寫入指令都拿 Postgres advisory lock `6020001`。`history` 拿不到就拒絕；`live` 拿不到就記 warning、下一輪再試；`e2e-scenario`、`correct-payment` 會等。`correct-payment` 的金額若會讓已退款超過原扣款就拒絕。

### 6.2 可重現

- 以**小時**為單位模擬，`history` 與 `live` 用同一個函式，所以兩種模式產生的業務資料逐筆相同（測試：`history(A..C)` ＝ `history(A..B)` 再接多輪 `live`）。
- 當下這一小時內決定並完成的事，用 `(SIM_SEED, 小時起點)` 的亂數；之後才發生的事或固定特徵（訂閱延遲、重新訂閱、取消時間、pending 處理時間、退款、活躍度、15% 下降、付款方式）用 `(SIM_SEED, 用途, 實體 id)` 的亂數，重建狀態時重算。產品事件用獨立的亂數流。
- 進度＝各表由 tick 寫入的時間（`users.created_at`、`subscription_events.received_at`、`payments.created_at`／`processed_at`、`product_events.received_at`），不用 `updated_at`（會被 `correct-payment` 改）；不另存狀態表。
- 產品事件的 90 天窗口與 30 天下降期以每次執行的結束時間計算，所以兩種模式的產品事件不保證逐筆相同。

### 6.3 業務參數（`SIM_*`，括號內為預設）

| 參數 | 預設 | 規則 |
|---|---|---|
| `SIM_SIGNUPS_FIRST_MONTH` | 520 | 第一個月註冊數（300 時訂閱只有約 7,400，不到規格 12,000） |
| `SIM_SIGNUP_GROWTH` | 0.03 | 每月註冊數成長率（24 個月實測：users 18,230、subscriptions 12,890、payments 98,611、product_events 約 190 萬；Andrew 2026-12-31 決定產品事件維持這個量） |
| `SIM_SUBSCRIBE_RATE` | 0.70 | 註冊後 14 天內訂閱的機率 |
| `SIM_PLAN_MIX` | `starter:0.45,pro:0.35,business:0.15,enterprise:0.05` | 首次訂閱方案分布 |
| `SIM_ANNUAL_SHARE` | 0.25 | 選年繳的比例 |
| `SIM_CANCEL_RATE` | 0.03 | 每個月有效訂閱預約取消的機率 |
| `SIM_RESUBSCRIBE_RATE` | 0.10 | 流失後 90 天內重新訂閱的機率（新的 subscription） |
| `SIM_PLAN_CHANGE_RATE` | 0.02 | 每次續約時變更方案或週期的機率（其中 60% 升級） |
| `SIM_PAYMENT_SUCCESS_RATE` | 0.92 | 每次扣款成功機率（重試也一樣） |
| `SIM_PAYMENT_DELAY_RATE` | 0.05 | 扣款先 `pending`、1–3 天後才處理的比例（Delayed Transaction） |
| `SIM_REFUND_RATE` | 0.02 | 成功扣款日後 1–30 天內被退款的機率 |
| `SIM_PARTIAL_REFUND_SHARE` | 0.30 | 退款中為部分退款（退 50%）的比例 |
| `SIM_EVENT_DAYS` | 90 | 產品事件只生成最近幾天 |
| `SIM_EVENT_DELAY_RATE` | 0.02 | 事件晚 1–5 天才被上游收到的比例 |
| 活躍度 | — | 付費中客戶每週 1–7 次 session（每人固定一個基準值），每次 2–6 個事件；約 15% 客戶在最近 30 天活躍度減半（讓「活躍度下降」有資料） |

### 6.4 每小時模擬規則（順序固定）

1. 新註冊：產生 users。
2. 新訂閱：符合條件的使用者建立 subscription＋`created` 事件＋首次扣款。
3. 續約日到期的訂閱：
   - 若 `cancel_at_period_end` → 狀態 `canceled`、`canceled` 事件，不扣款。
   - 否則依 `SIM_PLAN_CHANGE_RATE` 決定是否變更方案／週期（有變更寫 `plan_changed` 事件），再扣款。
   - 扣款成功 → 推進週期；失敗 → `past_due` 事件，3 天後重試，最多 3 次；重試成功 → `recovered` 事件並推進週期；3 次都失敗 → `canceled` 事件。
4. 預約取消：依 `SIM_CANCEL_RATE` 設 `cancel_at_period_end=true`、寫 `cancel_scheduled` 事件（狀態仍 `active`）。
5. pending 扣款到期處理 → 更新 `payment_status`、`processed_at`、`updated_at`。
6. 退款：建立 `refund` 交易，`original_payment_id` 指向原扣款，金額 = 全額或 50%，不超過原扣款剩餘可退金額。
7. 產品事件（只在最近 `SIM_EVENT_DAYS` 天）。

扣款金額：月繳 = `plans.monthly_price`；年繳 = `plans.annual_price`（`dbt/seeds/plans.csv`，與 dbt 同一份）。

實作時定下的細節：
- 首次扣款一定成功；`SIM_PAYMENT_SUCCESS_RATE` 用在續約扣款與重試。
- 只有成功的扣款會先 `pending`，到期一定變 `succeeded`；訂閱在扣款當下就推進週期。
- 「最多 3 次」＝續約扣款失敗後再重試 3 次，第 3 次重試失敗才 `canceled`；恢復時從原週期結束日往後推進。
- 方案變更是往上或往下一級；已在最高或最低一級時改成切換月繳／年繳。有變更時扣款晚 `plan_changed` 事件 1 秒，`effective_at` 不重複。
- 週期固定錨在開始日（1/31 → 2/28 → 3/31；2028 年 2/29）。
- 延遲的產品事件在「收到的那個小時」寫入，`event_timestamp` 往前 1–5 天；不會寫入未來時間。
- `live` 中 15% 下降的客戶會一直維持減半。

---

## 7. Ingestion 與 bronze 〔設計〕

### 7.1 對外函式（`ingestion/ingestion/extract.py`）

```python
def extract(source: str, since: datetime | None, until: datetime, run_id: str) -> ExtractResult
```

- `source` ∈ `users`、`subscription_events`、`payments`、`product_events`（§7.2）。
- 依 `next_cursor` 把 `[since, until)` 的資料拉完；每頁：
  1. 寫 MinIO 物件（§7.5）；
  2. 寫 bronze：每筆 `INSERT … ON CONFLICT (payload_hash) DO NOTHING`，每頁一個 transaction。
- HTTP：httpx，逾時 30 秒；非 2xx 直接丟例外（交給 Airflow 重試，不自己重試）。
- 回傳 `ExtractResult(pages, rows_received, rows_inserted)`，並 log 每頁一行（來源、頁碼、筆數、耗時）。

### 7.2 來源對照（`ingestion/ingestion/sources.py`）

| source | URL 變數 | 路徑 | id 欄位 | bronze 表 |
|---|---|---|---|---|
| `users` | `MOCK_USERS_URL` | `/users` | `user_id` | `bronze.raw_users` |
| `subscription_events` | `MOCK_SUBSCRIPTIONS_URL` | `/subscription-events` | `event_id` | `bronze.raw_subscription_events` |
| `payments` | `MOCK_PAYMENTS_URL` | `/payments` | `payment_id` | `bronze.raw_payments` |
| `product_events` | `MOCK_PRODUCT_EVENTS_URL` | `/events` | `event_id` | `bronze.raw_product_events` |

### 7.3 bronze 表（4 張同結構；Alembic `ingestion/migrations/`）

| 欄位 | 型別 | 限制 | 說明 |
|---|---|---|---|
| `payload_hash` | text | PK | `sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")))`；冪等的依據 |
| `source_id` | text | null | `payload[id 欄位]`；缺 id 時為 null（由 dbt 測試抓出） |
| `payload` | jsonb | not null | API 回應的一列，原封不動 |
| `extracted_at` | timestamptz | not null, default `now()` | 寫入時間；dbt incremental 與 freshness 用 |
| `batch_id` | text | not null | Airflow `run_id`；對應 MinIO 路徑 |

索引：`(extracted_at)`。

### 7.4 必要欄位與預期欄位（dbt 測試用，§8.5）

| source | 必要欄位 | 其他預期欄位 |
|---|---|---|
| users | `user_id`,`email`,`signup_date`,`updated_at` | `country`,`acquisition_channel`,`account_status`,`created_at` |
| subscription_events | `event_id`,`subscription_id`,`user_id`,`event_type`,`plan_id`,`billing_cycle`,`subscription_status`,`effective_at`,`received_at` | — |
| payments | `payment_id`,`user_id`,`subscription_id`,`transaction_type`,`amount`,`payment_status`,`payment_method`,`created_at`,`updated_at` | `original_payment_id`,`currency`,`processed_at` |
| product_events | `event_id`,`user_id`,`event_timestamp`,`received_at` | `event_type`,`session_id`,`properties` |

### 7.5 MinIO

- bucket：`raw-landing`
- 物件鍵：`<source>/<until 的 UTC 日期 YYYY-MM-DD>/<run_id 清理後>/page-<4 位頁碼>.jsonl.gz`（`run_id` 中 `[A-Za-z0-9._-]` 以外的字元換成 `_`）
- 內容：每行一筆 JSON；重跑同一 run 會覆蓋同一物件。

---

## 8. dbt 〔設計〕

### 8.1 專案設定（`dbt/dbt_project.yml` 重點）

```yaml
name: saas
models:
  saas:
    staging:      {+schema: silver, +materialized: view}
    intermediate: {+schema: silver, +materialized: table}
    marts:
      +schema: gold
      +materialized: table
      +grants: {select: ['api_reader']}
      +persist_docs: {relation: true, columns: true}
seeds:
  saas: {+schema: silver}
data_tests:
  +store_failures: true
  +schema: audit
on-run-end:
  - "grant usage on schema gold to api_reader"
```

- `macros/generate_schema_name.sql` 覆寫預設：自訂 schema 名稱原樣使用（`silver`、`gold`、`audit`），不加前綴。
- profile：`target: prod`，`host: postgres`、`dbname: warehouse`、`user: pipeline`、`schema: silver`、`threads: 4`。
- **權限只寫在這裡**；`api_reader` 在 silver、bronze、audit 沒有任何授權。

### 8.2 sources（`models/staging/sources.yml`）

source `bronze`，4 張表；`loaded_at_field: extracted_at`。

| 表 | warn_after | error_after |
|---|---|---|
| `raw_users` | 12 小時 | 24 小時 |
| `raw_subscription_events` | 6 小時 | 12 小時 |
| `raw_payments` | 2 小時 | 6 小時 |
| `raw_product_events` | 2 小時 | 6 小時 |

### 8.3 seed：`plans`（`dbt/seeds/plans.csv`；simulator 讀同一份）

| plan_id | plan_name | monthly_price | annual_price |
|---|---|---|---|
| starter | Starter | 19.00 | 190.00 |
| pro | Pro | 49.00 | 490.00 |
| business | Business | 99.00 | 990.00 |
| enterprise | Enterprise | 199.00 | 1990.00 |

型別：`plan_id`、`plan_name` text；價格 `numeric(12,2)`。

### 8.4 silver

所有 stg 都只取下游有用到的欄位；排除缺必要欄位的列（§7.4）。

**`stg_users`**（view；每個 `user_id` 取 `updated_at` 最新、同時間取 `extracted_at` 最新的一版）

| 欄位 | 型別 | 來源 |
|---|---|---|
| `user_id` | text | `payload->>'user_id'` |
| `email` | text | `payload->>'email'` |
| `signup_date` | date | `payload->>'signup_date'` |

**`stg_subscription_events`**（view；事件不可變，不去重——bronze 的雜湊已擋掉完全相同的重送）

| 欄位 | 型別 |
|---|---|
| `event_id` | text |
| `subscription_id` | text |
| `user_id` | text |
| `event_type` | text |
| `plan_id` | text |
| `billing_cycle` | text |
| `subscription_status` | text |
| `effective_at` | timestamptz |

**`stg_payments`**（view；每個 `payment_id` 取 `updated_at` 最新、同時間取 `extracted_at` 最新的一版）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `payment_id` | text | |
| `user_id` | text | |
| `subscription_id` | text | |
| `original_payment_id` | text | 退款才有 |
| `transaction_type` | text | |
| `amount` | numeric(12,2) | |
| `payment_status` | text | |
| `payment_method` | text | |
| `created_at` | timestamptz | |
| `processed_at` | timestamptz | |
| `_extracted_at` | timestamptz | 該版本進 bronze 的時間；incremental 用 |

**`stg_product_events`**（view）

| 欄位 | 型別 |
|---|---|
| `event_id` | text |
| `user_id` | text |
| `event_timestamp` | timestamptz |
| `_extracted_at` | timestamptz |

**`int_subscription_mrr_monthly`**（table；一列＝一個訂閱在一個月底的狀態）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `month` | date | 月份（1 日） |
| `subscription_id` | text | |
| `user_id` | text | |
| `plan_id` | text | 快照當下的方案 |
| `billing_cycle` | text | |
| `subscription_status` | text | 快照當下最後一筆事件的狀態 |
| `mrr` | numeric | `active`／`past_due`：月繳＝`monthly_price`、年繳＝`annual_price / 12`；`canceled`：0。不四捨五入 |
| `is_closed` | boolean | 該月是否已結束（以資料最新時間 `max(effective_at)` 判斷） |

規則：快照時間＝下個月 1 日 00:00（當月未結則為資料最新時間）；取 `effective_at` 早於快照時間的最後一筆事件。月份範圍：訂閱第一筆事件的月份到它變成 `canceled` 的月份（含）；未取消的到當月。唯一鍵 `(subscription_id, month)`。

### 8.5 gold

**`fct_payments`**（incremental，`unique_key: payment_id`；新進條件 `_extracted_at > max(_extracted_at)`）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `payment_id` | text | PK |
| `user_id` | text | |
| `subscription_id` | text | |
| `original_payment_id` | text | 退款指向原扣款 |
| `transaction_type` | text | `charge`／`refund` |
| `amount` | numeric(12,2) | |
| `payment_status` | text | `pending`／`succeeded`／`failed` |
| `payment_method` | text | |
| `created_at` | timestamptz | |
| `processed_at` | timestamptz | |
| `_extracted_at` | timestamptz | |

**`fct_product_events`**（incremental，`unique_key: event_id`）

| 欄位 | 型別 |
|---|---|
| `event_id` | text（PK） |
| `user_id` | text |
| `event_timestamp` | timestamptz |
| `_extracted_at` | timestamptz |

**`mart_monthly_revenue`**（一列＝一個月；Dashboard、Revenue、Churn、Payments 彙總共用）

| 欄位 | 型別 | 定義（DESIGN §10） |
|---|---|---|
| `month` | date | PK |
| `is_closed` | boolean | |
| `mrr` | numeric | Σ 該月底各客戶 MRR |
| `arr` | numeric | `mrr × 12` |
| `customers` | int | 該月底 MRR > 0 的 user 數 |
| `arpc` | numeric | `mrr / customers`；customers = 0 為 null |
| `new_mrr` | numeric | 上月底 MRR = 0、本月底 > 0 者的本月底 MRR |
| `expansion_mrr` | numeric | 兩月都 > 0 且增加者的增加量 |
| `contraction_mrr` | numeric | 兩月都 > 0 且減少者的減少量（正數） |
| `churned_mrr` | numeric | 上月底 > 0、本月底 = 0 者的上月底 MRR（正數） |
| `mrr_growth_rate` | numeric | `(mrr − 上月 mrr) / 上月 mrr`；上月為 0 或第一個月為 null |
| `customers_start` | int | 上月底 customers |
| `customers_churned` | int | 上月底是客戶、本月底不是的人數 |
| `churn_rate` | numeric | `customers_churned / customers_start`；分母 0 為 null |
| `cash_revenue` | numeric | 依 `processed_at` 歸月：成功 charge 金額 − 成功 refund 金額 |
| `charges_succeeded` | int | 依 `processed_at` 歸月的成功 charge 筆數 |
| `charges_failed` | int | 同上，失敗筆數（每次重試各算一筆） |
| `payment_success_rate` | numeric | `succeeded / (succeeded + failed)`；分母 0 為 null |
| `charged_amount` | numeric | 依 `processed_at` 歸月的成功 charge 金額 |
| `refunded_amount` | numeric | 原扣款在本月處理、後來被成功退款的金額（按原始付款月歸屬） |
| `refund_rate` | numeric | `refunded_amount / charged_amount`；分母 0 為 null |
| `failed_amount` | numeric | 依 `processed_at` 歸月的失敗 charge 金額（每次嘗試各算） |

客戶 MRR＝同一 user 同月所有訂閱 `mrr` 加總（同時只有一個有效訂閱，回流當月舊訂閱為 0）。月份範圍：第一筆訂閱事件的月份到當月。

**`mart_customer_metrics`**（一列＝一個 user）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `user_id` | text | PK |
| `email` | text | |
| `signup_date` | date | |
| `current_plan_id` | text | 最新一個訂閱的方案；從未訂閱為 null |
| `current_status` | text | 最新訂閱狀態：`active`／`past_due`／`canceled`；從未訂閱為 `none` |
| `current_mrr` | numeric | 當月（未結）MRR |
| `lifetime_value` | numeric | 成功 charge 金額 − 成功 refund 金額（全部期間） |
| `last_active_at` | timestamptz | 最後一筆產品事件時間；沒有為 null |
| `active_days_30d` | int | 參考時間前 30 天內有事件的天數 |
| `active_days_prev_30d` | int | 參考時間前 31–60 天內有事件的天數 |
| `is_activity_declining` | boolean | `active_days_prev_30d >= 4` 且 `active_days_30d <= active_days_prev_30d / 2` |
| `activity_as_of` | timestamptz | 參考時間＝`fct_product_events` 的 `max(event_timestamp)` |

**`mart_plan_performance`**（一列＝一個月 × 一個方案）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `month` | date | PK 之一 |
| `plan_id` | text | PK 之一 |
| `plan_name` | text | 來自 seed |
| `mrr` | numeric | 該月底此方案訂閱的 MRR 加總 |
| `active_subscriptions` | int | 該月底 `mrr > 0` 的訂閱數 |
| `churned_subscriptions` | int | 上月底此方案 `mrr > 0`、本月底為 `canceled` 的訂閱數 |

**`mart_cohort_retention`**（一列＝註冊月 × 經過月數）

| 欄位 | 型別 | 說明 |
|---|---|---|
| `cohort_month` | date | 註冊月，PK 之一 |
| `months_since` | int | 0 起算，PK 之一 |
| `cohort_size` | int | 該月註冊、且曾成為客戶的人數 |
| `retained_customers` | int | 其中在 `cohort_month + months_since` 月底是客戶的人數 |
| `retention_rate` | numeric | `retained_customers / cohort_size` |

### 8.6 dbt 測試

| 對象 | 測試 | 嚴重度 | 用途 |
|---|---|---|---|
| 4 張 bronze source | 自訂 `has_required_keys`（§7.4 必要欄位；只檢查最近 7 天的 `extracted_at`） | warn | 缺欄位的列存進 `audit`＝隔離區（Missing Fields） |
| 4 張 bronze source | 自訂 `no_unexpected_keys`（必要＋預期欄位以外的鍵；最近 7 天） | warn | Schema Change |
| 4 張 bronze source | freshness（§8.2） | warn／error | Data Freshness |
| `stg_subscription_events` | `event_id` unique | error | |
| `int_subscription_mrr_monthly` | `subscription_id \|\| '|' \|\| month` unique | error | |
| `fct_payments` | `payment_id` unique、not_null；`transaction_type`、`payment_status` accepted_values；`original_payment_id` relationships → `fct_payments.payment_id` | error | Duplicate Payment、退款可回溯 |
| `fct_payments` | 自訂 singular：退款總額不超過原扣款 | error | |
| `fct_product_events` | `event_id` unique | error | |
| `mart_monthly_revenue` | `month` unique；singular：MRR 恆等式 `mrr = 上月 mrr + new + expansion − contraction − churned` | error | Incorrect Metric |
| `mart_monthly_revenue` | singular：`Σ cash_revenue` = `fct_payments` 成功 charge − 成功 refund 的總和 | error | Revenue Reconciliation |
| `mart_plan_performance` | singular：各月 `Σ mrr` = `mart_monthly_revenue.mrr` | error | MRR Consistency |
| `mart_customer_metrics` | `user_id` unique | error | |
| `int_subscription_mrr_monthly`、`mart_monthly_revenue`、`mart_customer_metrics` | dbt unit tests：手算固定情境（3 個客戶、3 個月，涵蓋年繳、方案變更、寬限期救回、預約取消、部分退款） | — | 指標正確性 |

---

## 9. Airflow DAG 〔設計〕

Airflow 單一容器（standalone 模式，LocalExecutor），DAG 在 `airflow/dags/`。dbt 專案掛載於 `/opt/dbt`；結果檔目錄掛載給 backend 唯讀。

### 9.1 `revenue_pipeline`（`revenue_pipeline.py`）

| 設定 | 值 |
|---|---|
| schedule | `@hourly` |
| start_date | `PIPELINE_START` |
| catchup | `True` |
| max_active_runs | 1 |
| default_args | `retries=3`、`retry_delay=30 秒`、`retry_exponential_backoff=True`、`max_retry_delay=10 分鐘` |

| task | 類型 | 內容 | 上游 |
|---|---|---|---|
| `extract_users` | Python | `extract("users", since, until, run_id)` | — |
| `extract_subscription_events` | Python | 同上 | — |
| `extract_payments` | Python | 同上 | — |
| `extract_product_events` | Python | 同上 | — |
| `dbt_build` | Bash | `dbt build --project-dir /opt/dbt --profiles-dir /opt/dbt --target prod --target-path target`（結果檔 `target/run_results.json`） | 4 個 extract |

時間窗：`until = data_interval_end`；`since = 上次成功執行的 data_interval_end − INGEST_OVERLAP_HOURS`，沒有成功紀錄則為 `None`（全量）。取「上次成功」用 Airflow 提供的執行紀錄（context 欄位名稱於階段 3 依實際版本確認並以測試固定）。

### 9.2 `freshness_check`（`freshness_check.py`）

| 設定 | 值 |
|---|---|
| schedule | `*/15 * * * *` |
| catchup | `False` |
| task `dbt_source_freshness` | `dbt source freshness … --target-path target-freshness`（結果檔 `target-freshness/sources.json`）；有 error 則 task 失敗 |

---

## 10. Backend API 〔設計〕

FastAPI；分層 `app/api`（路由、參數驗證）→ `app/services`（商業邏輯）→ `app/repositories`（psycopg＋參數化 SQL）；`app/schemas` 放 Pydantic 回應模型。

### 10.1 設定

| 變數 | 說明 |
|---|---|
| `WAREHOUSE_DSN` | `api_reader` 帳號連 `warehouse` |
| `AIRFLOW_API_URL` | `http://airflow:8080` |
| `AIRFLOW_VIEWER_PASSWORD` | 帳號 `viewer`；以 `/auth/token` 取 JWT |
| `DBT_RUN_RESULTS_PATH` | `/dbt-artifacts/target/run_results.json` |
| `DBT_SOURCES_PATH` | `/dbt-artifacts/target-freshness/sources.json` |

### 10.2 共通

| 項目 | 規則 |
|---|---|
| 分頁 | `page` ≥ 1（預設 1）、`page_size` 1–200（預設 50）；回應 `{"data":[…],"page":1,"page_size":50,"total":123}` |
| 排序 | `sort=<欄位>` 或 `sort=-<欄位>`（遞減）；欄位白名單見各 endpoint，其他值回 422 |
| 月份範圍 | `from`、`to` 格式 `YYYY-MM`，含頭含尾；預設最近 12 個月 |
| 錯誤 | `{"error":{"code":"…","message":"…","details":…}}`；`validation_error`→422、`not_found`→404、`upstream_unavailable`→503（資料庫或 Airflow 連不到）、`internal_error`→500 |
| 文件 | `/docs`（OpenAPI，FastAPI 內建） |

### 10.3 Endpoints

| Endpoint | 參數 | 回應 `data`（或物件）欄位 | 來源 |
|---|---|---|---|
| `GET /api/v1/overview` | `month`（預設最新） | `month, is_closed, mrr, arr, total_revenue(=cash_revenue), active_customers(=customers), churn_rate, revenue_growth(=mrr_growth_rate), arpc` | mart_monthly_revenue |
| `GET /api/v1/revenue` | `from, to` | 每月 `month, is_closed, mrr, arr, new_mrr, expansion_mrr, contraction_mrr, churned_mrr, mrr_growth_rate, cash_revenue` | mart_monthly_revenue |
| `GET /api/v1/customers` | `q`（比對 user_id、email 開頭）、`plan_id`、`status`、`declining`（bool）、`sort`（`signup_date, lifetime_value, last_active_at, current_mrr`）、分頁 | mart_customer_metrics 全部欄位 | mart_customer_metrics |
| `GET /api/v1/customers/{customer_id}` | — | `{customer:{…同上…}, payments:[fct_payments 欄位（不含 _extracted_at），新到舊，最多 100 筆]}`；不存在回 404 | mart_customer_metrics、fct_payments |
| `GET /api/v1/churn` | `from, to` | `{monthly:[month, customers_start, customers_churned, churn_rate, churned_mrr], cohorts:[cohort_month, months_since, cohort_size, retained_customers, retention_rate]}` | mart_monthly_revenue、mart_cohort_retention |
| `GET /api/v1/payments` | `status`、`type`、`date_from`、`date_to`（YYYY-MM-DD，對 `created_at`）、`sort`（`created_at, processed_at, amount`）、分頁；`from, to`（月份，給 summary） | `{summary:[month, cash_revenue, charges_succeeded, charges_failed, payment_success_rate, charged_amount, refunded_amount, refund_rate, failed_amount], reconciliation:{cash_revenue_total, transactions_net_total, difference}, data:[…fct_payments…], page, page_size, total}` | mart_monthly_revenue、fct_payments |
| `GET /api/v1/plans` | `month`（預設最新） | 每方案 `plan_id, plan_name, mrr, mrr_share, active_subscriptions, churned_subscriptions` | mart_plan_performance |
| `GET /api/v1/pipeline/runs` | `dag_id`（`revenue_pipeline`／`freshness_check`，預設全部）、`state`、分頁（`page_size` ≤ 50） | `{data:[dag_id, run_id, state, logical_date, start_date, end_date, duration_seconds, tasks:[task_id, state, start_date, end_date, duration_seconds, try_number]], latest_failure:{dag_id, run_id, end_date}|null, page, page_size, total}` | Airflow REST API v2 |
| `GET /api/v1/data-sources` | — | `{sources:[source, max_loaded_at, status(pass/warn/error), checked_at], tables:[schema, table, description, row_count_estimate, last_built_at, columns:[name, type, description]]}` | dbt `sources.json`；Postgres 系統目錄（`api_reader` 看得到的 gold 表、欄位、註解、`reltuples`）；`run_results.json`（各模型完成時間） |
| `GET /api/v1/data-quality` | — | `{generated_at, results:[test_name, target, status(pass/warn/fail/error), failures, message]}` | dbt `run_results.json` |
| `GET /health` | — | `{status:"ok", database:"ok"}`；資料庫連不到回 503 | — |
| `GET /metrics` | — | Prometheus 格式 | prometheus-client |

---

## 11. Frontend 〔設計〕

Next.js（App Router）＋TypeScript＋Tailwind＋shadcn/ui＋Recharts。

### 11.1 路由

| 路徑 | 頁面 | 呼叫 |
|---|---|---|
| `/` | Dashboard | overview、revenue、plans |
| `/customers` | 客戶列表＋Cohort Retention | customers、churn |
| `/customers/[id]` | 客戶詳細 | customers/{id} |
| `/payments` | 交易、成功率、退款、月收款、對帳 | payments |
| `/pipeline` | DAG／task 狀態、失敗歷史、新鮮度、品質；失敗時頁首橫幅 | pipeline/runs、data-quality、data-sources |
| `/data` | 資料來源、表、欄位、筆數、描述 | data-sources |

### 11.2 資料讀取（`lib/data.ts`，唯一出入口）

- `NEXT_PUBLIC_DATA_MODE=live`：server component 呼叫 backend（容器內 `http://backend:8000`）。
- `NEXT_PUBLIC_DATA_MODE=snapshot`：讀 build 時內嵌的 `snapshot.json`，格式 `{"generated_at":"…","responses":{"<路徑?排序後的查詢字串>": <回應>}}`；查無對應鍵時顯示「快照沒有這筆資料」。
- 頁面元件只呼叫 `lib/data.ts` 的函式，不直接 fetch。

### 11.3 HTML 快照（`make snapshot`）

匯出清單（鍵＝路徑＋查詢字串）：overview（全部月份）、revenue（全部月份）、plans（全部月份）、churn（全部月份）、customers（`sort=-lifetime_value` 前 200 筆、`declining=true` 全部）、customers/{id}（前 20 位）、payments（最近 500 筆＋全部月份 summary）、pipeline/runs（最近 50 筆）、data-quality、data-sources。輸出單一 HTML（DESIGN Q17），≤ 5 MB；頁首常駐「快照資料，產生於 `generated_at`」。

---

## 12. 監控 〔設計〕

| 來源 | 指標 |
|---|---|
| backend `/metrics` | `http_requests_total{method,path,status}`、`http_request_duration_seconds{method,path}`（histogram） |
| postgres_exporter | 預設指標（連線數、資料庫大小） |

Grafana：`infrastructure/monitoring/grafana/` 下 provisioning（Prometheus 資料來源＋一個 dashboard：請求量、延遲 p95、錯誤率、連線數、資料庫大小）。Prometheus 保留 7 天。

---

## 13. 部署 〔設計〕

### 13.1 compose 服務

| 服務 | profile | 映像 | 主機連接埠（127.0.0.1） | 記憶體上限 | volume（`DATA_ROOT` 下） |
|---|---|---|---|---|---|
| `postgres` | core | postgres | 55434 | 768m | `postgres/` |
| `minio` | core | minio | 59000（API）、59001（console） | 256m | `minio/` |
| `mock-users` | core | 本專案 mock-services | 58101 | 128m | — |
| `mock-subscriptions` | core | 同上 | 58102 | 128m | — |
| `mock-payments` | core | 同上 | 58103 | 128m | — |
| `mock-product-events` | core | 同上 | 58104 | 128m | — |
| `simulator` | core | 本專案 simulator | — | 256m | — |
| `backend` | core | 本專案 backend | 58000 | 256m | dbt 結果檔（唯讀） |
| `frontend` | core | 本專案 frontend（production build） | 53000 | 256m | — |
| `airflow` | pipeline | 本專案 airflow（含 ingestion、dbt） | 58080 | 2g | dbt 結果檔 |
| `prometheus` | monitoring | prometheus | 59090 | 256m | `prometheus/` |
| `grafana` | monitoring | grafana-oss | 53001 | 256m | `grafana/` |
| `postgres-exporter` | monitoring | postgres_exporter | — | 64m | — |

容器內連接埠：postgres 5432、mock 皆 8000、backend 8000、frontend 3000、airflow 8080。postgres 主機埠用 55434，因為 55432 被本機 YouBike 的 Postgres 長期占用。4 個 mock 共用一個映像 `saas-mock-services:dev`（由 `mock-users` build，其餘 `pull_policy: never`）。

Postgres 低記憶體設定（compose `command` 的 `-c` 參數）：`shared_buffers=128MB`、`effective_cache_size=256MB`、`work_mem=8MB`、`maintenance_work_mem=64MB`、`max_connections=50`。每個服務都有 healthcheck；`depends_on` 用 `condition: service_healthy`。

### 13.2 外接硬碟（`/Volumes/WD_BLACK/saas-revenue-intelligence/`）

| 子目錄 | 內容 |
|---|---|
| `data/` | 各服務 volume（`DATA_ROOT`） |
| `offline-bundle/` | `docker save` 打包檔 |
| `snapshots/` | HTML 快照 |
| `backups/` | `pg_dump` 與 MinIO 鏡像 |
| `cache/npm/` | npm 快取（uv 快取沿用 `/Volumes/WD_BLACK/uv-cache/`） |

### 13.3 Makefile

| 目標 | 作用 |
|---|---|
| `check-drive` | 外接硬碟已掛載且剩餘空間 ≥ 20 GB，否則停止並說明 |
| `up` / `down` | `up`：`check-drive` 後啟動（`PROFILES` 變數選 profile，預設 `core`）；`down`：停止全部 profile |
| `stats` | `docker stats --no-stream` 列出本專案容器的記憶體用量與上限 |
| `demo` | `up` 全部 profile → 等 simulator 完成 history → 觸發一次 `revenue_pipeline` |
| `snapshot` | 匯出 §11.3 的資料並 build 單一 HTML 到 `snapshots/` 與 `docs/demo/` |
| `offline-bundle` | build 全部映像並 `docker save` 到 `offline-bundle/` |
| `deploy VERSION=<sha>` | 拉 GHCR 上該版本映像並重啟 |
| `test` / `lint` | 跑全部測試／lint 與型別檢查 |
| `backup` / `restore` | §13.2 `backups/` |

---

## 14. CI/CD 〔設計〕

### 14.1 `.github/workflows/ci.yml`（每個 PR、push 到 main）

| job | 內容 |
|---|---|
| `lint` | ruff（含 `T20`）、ESLint（含 `no-console`） |
| `typecheck` | mypy、tsc |
| `unit` | pytest（`-m "not integration"`）、前端元件測試 |
| `integration` | compose 啟動 postgres、minio、mocks → pytest `-m integration` |
| `dbt` | 小規模 seed 生成資料 → `dbt build` |
| `build` | build 全部映像（不推送） |
| `spec-check` | §14.3 |

### 14.2 `.github/workflows/cd.yml`（合併到 main 後）

1. build 全部映像，標 `sha-<commit>` 與 `main`，推到 `ghcr.io/<帳號>/saas-revenue-intelligence-<服務>`。
2. 打 tag `v*` 時：建立 GitHub Release，附 `make snapshot` 的 HTML（在 CI 以 compose 跑小規模資料產生）。

### 14.3 SPEC 檢查（`infrastructure/scripts/check_spec_updated.sh`）

PR 改到下列任一路徑，而 `docs/SPEC.md` 沒有改動 → 失敗：
`mock-services/`、`simulator/`、`ingestion/`、`dbt/models/`、`dbt/seeds/`、`dbt/macros/`、`airflow/dags/`、`backend/app/api/`、`backend/app/schemas/`、`frontend/lib/data.ts`、`docker-compose.yml`、`.env.example`、`Makefile`。

---

## 15. 測試清單 〔設計〕

| 檔案（預計） | 層 | 驗證 |
|---|---|---|
| `simulator/tests/test_state_machine.py` | unit | 狀態轉換、寬限期重試、預約取消、退款上限 |
| `simulator/tests/test_reproducible.py` | integration | 同 seed 同範圍逐筆相同；history 接 live ＝ 一次 history；重建狀態＝記憶體狀態；鎖與重跑 |
| `simulator/tests/test_volumes.py` | integration | 24 個月資料量 ≥ 規格初始目標；外鍵與 18 條商業不變式 |
| `mock-services/tests/test_pagination.py` | integration | cursor 分頁不漏不重；`since`／`until` 邊界 |
| `mock-services/tests/test_faults.py` | unit | 各 `FAULT_*` 的效果 |
| `mock-services/tests/test_cursor.py` | unit | 時間參數與 cursor 的解析、拒絕不合法與注入字串、輸出格式 |
| `mock-services/tests/test_app.py` | unit | 422 參數驗證、各 SERVICE 只掛自己的端點、`/health` 503、請求層故障 |
| `ingestion/tests/test_extract.py` | integration | 寫 MinIO 與 bronze；重跑筆數不變；缺 id 的列 `source_id` 為 null |
| `ingestion/tests/test_window.py` | unit | 時間窗計算（第一次、正常、失敗後） |
| `dbt` 測試 | data | §8.6 |
| `backend/tests/test_api_*.py` | integration | 每個 endpoint 對真資料庫；參數驗證 422；錯誤格式；Airflow 連不到回 503 |
| `backend/tests/test_permissions.py` | integration | `api_reader` 讀得到 gold，讀不到 silver、bronze、audit |
| `frontend/tests/e2e/*.spec.ts` | e2e | 每頁三態；E2E 情境（`e2e-scenario` → pipeline → 網站看到新客戶與收款） |
| `frontend/tests/snapshot.spec.ts` | e2e | 快照斷網開啟、每頁有數字、與 live 同時間點一致 |

---

## 16. 變更紀錄

| 日期 | 版本 | 變更 |
|---|---|---|
| 2026-12-31 | v0.1 | 初版，依 DESIGN v0.2（最小可行原則；`mart_churn_analysis` 併入 `mart_monthly_revenue`） |
| 2026-12-31 | v0.1.1 | 記憶體解法定案（上限、profile、壓低 Airflow 與 Postgres）；`make up` 不檢查其他專案的容器 |
| 2026-12-31 | v0.2（階段 2） | postgres 主機埠 55432→55434（與 YouBike 衝突）；`init.sql`→`init.sh`；新增 `SIM_PLANS_CSV`、`make stats`；Postgres 低記憶體設定寫明；§5 已實作：時間參數須帶時區、cursor 格式、時間戳 6 位小數、故障注入的順序與範圍；§4、§6 已實作：以小時為單位模擬、advisory lock、`SIM_SIGNUPS_FIRST_MONTH` 300→520、§6.4 實作細節 |
