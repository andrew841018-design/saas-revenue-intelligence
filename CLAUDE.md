# CLAUDE.md — SaaS Revenue Intelligence Platform

本專案給 Claude Code 的規則。設計在 `docs/DESIGN.html`，欄位層級的實作規格在 `docs/SPEC.md`。全域規則（`~/.claude/CLAUDE.md` §3：不派審查席、不辯論、測試從嚴）照常適用，本檔補充專案專屬的部分。

## 開發流程與關卡

- 12 個階段（DESIGN §20），**每個階段審過才推進**：
  1. 進入階段先用 plan mode 提出計畫（要動的檔、設計決策、測試情境清單、驗收方式），Andrew 批准才實作。
  2. 在主線 `saas_dev` 上實作（耗時工作先在 `saas_heavy_task` 做好，主線到該階段時 merge 進來）；先寫會失敗的測試再實作。階段做完從 `saas_dev` 切出 `phase-<N>-<名稱>` 開 PR 到 `main`。
     **commit 粒度**：每個 commit 都要完成到某種程度的進度——一個可運作、測試通過的完整部分（例如一個元件、一組端點、一條資料流）。不提交半成品、零碎修改或「修 typo」這類小 commit；小修正併進它所屬的那個 commit（push 前整理）。
  3. 自我驗證：整套測試、lint、型別檢查、該階段驗收證據（實際指令與輸出）。
  4. 開 PR：寫做了什麼、驗收證據、SPEC 改了哪些、要 Andrew 特別看的地方。
  5. Andrew 在 GitHub 審 PR、留 comment；依 comment 修改後推到同一 branch。
  6. **Andrew 合併＝該階段核准**。Claude 不合併 PR、不直接 commit 到 `main`，合併前不開始下一階段。
- 階段內遇到需要 Andrew 決定的事，先問，不自己決定。

## 設計原則（Andrew 定的）

- **最小可行**：任何設計，能沒有就沒有。每張表、每個欄位、每個檔案都要說得出誰用它；沒人用就不建。
- **能交給 Airflow、dbt 的就交給它們**：重試、退避、排程、重跑、backfill、watermark、執行紀錄、失敗狀態交給 Airflow；權限、資料品質、隔離區、新鮮度、欄位描述交給 dbt。不重寫它們已有的功能。
- **全部免費**：只用開源與免費方案；新增工具前先確認免費，並請 Andrew 批准（規格要求額外技術需批准）。
- **至少能離線展示**：執行期間不連外部網站；不用 CDN、不用 `next/font/google`。
- **檔案盡量放外接硬碟** `/Volumes/WD_BLACK/saas-revenue-intelligence/`：資料、打包檔、快照、備份、快取。路徑一律從 `DATA_ROOT` 等設定來，不寫死。

## 程式規範

- **不用 print，一律 logging**；前端不用 `console.*`。lint 規則擋（ruff `T20`、ESLint `no-console`）。
- **權限只寫在 dbt 設定**（`grants`、`on-run-end`）；Postgres 初始化腳本只建 database 與帳號。
- 時間一律 UTC `timestamptz`；金額 USD；命名照 SPEC §1，同一概念全專案同名。
- 秘密只放 `.env`，不進 git。

## SPEC 同步

- 改到 SPEC 涵蓋的東西（schema、欄位、API、DAG、設定、連接埠、檔案位置），**同一個 PR 更新 `docs/SPEC.md`**，並在「變更紀錄」加一行；實作後把該節的 `〔設計〕` 改成 `〔已實作：<路徑>〕`。CI 會檢查。

## 本機資源

- 只開該階段需要的 compose profile（平常 `core`；做 pipeline 加 `pipeline`；`monitoring` 只在階段 10–12 與展示時開）。
- 每個服務都有記憶體上限（SPEC §13.1）；Airflow 與 Postgres 依 SPEC 的低記憶體設定跑。
