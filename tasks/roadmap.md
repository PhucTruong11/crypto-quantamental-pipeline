# Lộ trình triển khai tiếp theo (sau PR #32 · 25/12/2026)

[Kế hoạch kiểm chứng Gold](plan.md) · [Checklist sau PR #30](todo.md) · [Kế hoạch Airflow & Web](airflow-web/plan.md) · [Kế hoạch DAG & Cẩm nang Airflow](airflow-web/dag-plan-and-guide.md) · [Airflow mẫu](airflow-web/airflow-example.md)

Tài liệu này chốt thứ tự triển khai từ hiện trạng `main` (`74ab15a`) tới vận hành tự động hoàn chỉnh, nhằm tránh viết DAG Airflow trước khi có lớp giám sát độ mới (`ops`) và lớp công bố Serving an toàn (`WAP`).

> Phần hiện trạng dưới đây là baseline lập kế hoạch ngày 24–25/12. Kết quả vận hành ngày 26/12 được ghi trong [HISTORY.md](../HISTORY.md), gồm Cosmos Daily/Hourly, Ops và lần rebuild 405 mục. Đối chiếu ngày ghi trước khi dùng số liệu hoặc trạng thái scheduler trong tài liệu này.

## Theo dõi hai cảnh báo dữ liệu ngày 26/12/2026

Hai cảnh báo vẫn mở sau nghiệm thu. Giữ severity `warn`, các giá trị nguồn và bằng chứng audit. Không tăng ngưỡng hoặc điền dữ liệu để làm xanh kiểm thử.

| Cảnh báo | Nơi kiểm tra | Cách xử lý và điều kiện hoàn tất |
|---|---|---|
| 14 cặp giá ngày Binance/OKX lệch trên 1% trong 17.935 cặp đối chiếu | `main_audit.assert_binance_okx_close_diff`, test [giá liên sàn](../dbt/tests/assert_binance_okx_close_diff.sql) | Ưu tiên `review_window = 'RECENT'`, hiện có METIS ngày 24/12 lệch 1,034%. Kiểm đúng spot, base/quote, mapping và cùng nến ngày UTC đã đóng. Đối chiếu Raw của cả hai nguồn và công thức `abs(Binance - OKX) / Binance`. Nếu lỗi mapping/ingestion, sửa nguyên nhân, thử cô lập rồi nạp lại đúng mã/ngày được phê duyệt, rebuild và đối soát. Nếu cả hai giá nguồn đúng, ghi nhận chênh lệch thị trường kèm bằng chứng, giữ Binance làm nguồn tính lợi suất. Cảnh báo lịch sử có thể còn tồn tại sau khi đã giải trình. |
| 18 ngày thiếu snapshot DefiLlama thực thu, gồm 06–11/12, 13–23/12 và 25/12 | `main_audit.assert_defillama_snapshot_gaps`, test [khoảng trống snapshot](../dbt/tests/assert_defillama_snapshot_gaps.sql) | Tìm bản thu ngày tương ứng trong Raw hoặc pending archive. Chỉ replay khi có provenance và thời điểm thu hợp lệ. Nếu không có bản thu, giữ khoảng trống và NULL, kiểm lịch Daily, retry và watchdog để tránh phát sinh thêm. Lịch sử hồi cứu `fact_defillama_history` dùng cho nghiên cứu, giữ thời điểm tải và trạng thái thiếu, không biến thành snapshot đã biết trong quá khứ. Hoàn tất khi từng khoảng trống được khôi phục từ bản thu hợp lệ hoặc ghi rõ không thể phục hồi và giới hạn sử dụng. |

Đây là hướng xử lý tiếp theo, chưa thực hiện sửa hoặc nạp lại hai nguồn trong đợt đóng gói commit này. Trước khi triển khai Serving, cần chốt quy tắc chấp nhận cảnh báo và hiển thị độ phủ cho người dùng. Bài toán cần dữ liệu point-in-time phải giới hạn theo thời điểm thực sự quan sát được.

---

## 1. Hiện trạng thực tế trên `main` (đồng bộ sau PR #35 · 26/12/2026)

| Thành phần | Trạng thái | Ghi chú thực tế |
|---|---|---|
| **Ingestion** ([src/ingestion/](../src/ingestion/)) | Đã triển khai & nghiệm thu | Binance `1h`/`1d`, OKX `1d`, DefiLlama + [defillama_snapshot.py](../src/ingestion/defillama_snapshot.py) + cho phép `revenue_*` âm cho L2. Mốc chốt `26/12/2026 07:00 UTC`: `108.350` nến 1h (90 ngày), `19.300` nến 1d Binance, `17.935` nến 1d OKX, `200` snapshot DeFi + `4.500` dòng lịch sử hồi cứu tách riêng. |
| **dbt Bronze / Silver / Gold / Ops** ([dbt/models/](../dbt/models/)) | Đã triển khai & nghiệm thu | Đủ Bronze, Silver, Gold (`fact_defillama_history`), Ops (`ops_symbol_freshness`, `ops_quality_summary`), Freshness 2 lớp (`bronze/sources.yml`, `assert_no_stale_active_symbols`). Rebuild chốt sổ đạt `403/405` mục, `2` cảnh báo `main_audit`, `0` lỗi. |
| **Airflow DAGs + Cosmos** ([infra/dags/](../infra/dags/)) | Đã triển khai & nối WAP publish | Đủ 5 DAG (`platform_check`, `batch_hourly` gồm `refresh_ops_hourly` + `publish_hourly`, `batch_daily` với 23 Cosmos nodes + `publish_daily`, `watchdog --check-serving`, `maintenance`) dùng `BudgetDockerOperator`; đã kiểm chứng offline contract + chạy live trên `airflow-platform` (hiện đang dừng sạch). |
| **UI Serving & Preview** ([dashboard/](../dashboard/), [web/](../web/)) | Đã nối hợp đồng Serving đầy đủ | Streamlit & QuantVision React/FastAPI đã khớp toàn bộ view `serving.*` (gồm `pipeline_health`, `feature_orderflow_daily`, `fact_defillama_history`) và kiểm chứng E2E qua `crypto_quant_reader` trên PostgreSQL 16 cô lập. |
| **CI Silver/Gold & Idempotency** ([tests/integration/](../tests/integration/)) | Còn thiếu phần dbt Silver/Gold | Đã có `test_dbt_bronze.py`, `test_phase1a_pipeline.py` và `test_serving_wap_postgres.py` trên CI; còn thiếu `test_dbt_silver.py`, `test_dbt_gold_and_freshness.py` và `scripts/check_idempotency.py`. |
| **Serving Loader (WAP)** ([src/load/](../src/load/), [sql/serving/](../sql/serving/)) | Đã triển khai & kiểm chứng cô lập | Đủ DDL `sql/serving/` (backing tables trong `state`, 15 views `serving.*`, `SELECT`-only cho `crypto_quant_reader`), CLI WAP `src/load/cli.py` (`migrate`/`publish`/`rollback`/`status`), kiểm chứng lỗi giữa chừng, retry, stale/collision, rollback và đối soát trên PostgreSQL 16 cô lập; chưa chạy publish vào `warehouse-laplaptech` thật khi Docker platform đang tắt. |
| **Streaming Radar 5m** ([src/streaming/](../src/streaming/)) | Chưa có (`.gitkeep`) | Phase 2 (Binance WebSocket 5m → Redpanda → Detector → `serving.realtime_alerts`). |

---

## 2. Thứ tự thực hiện và phụ thuộc

```mermaid
flowchart LR
    S1["Chặng 1<br/>Freshness 2 lớp, Ops<br/>& CI Silver/Gold"]
    S2["Chặng 2<br/>Serving DDL & Loader<br/>Write–Audit–Publish"]
    S3["Chặng 3<br/>4 Airflow DAGs<br/>trên Shared Platform"]
    S4["Chặng 4 (Phase 2)<br/>Streaming Radar 5m<br/>& Redpanda"]
    P0["Song song<br/>Chụp DefiLlama hằng ngày<br/>& đồng bộ README"]

    S1 --> S2 --> S3 --> S4
    S1 -.-> P0
```

**Nguyên tắc:** Không kích hoạt lịch Airflow, không bật Windows Task Scheduler, không ghi PostgreSQL `serving` thật trước khi đạt các điểm dừng kiểm chứng trên bản sao/fixture cô lập.

---

## 3. Chi tiết từng chặng

### Chặng 1 · Freshness 2 lớp, Ops Models & CI Silver/Gold *(Ưu tiên làm ngay)*

**Mục tiêu:** Khóa hồi quy tự động cho Silver/Gold trên CI, phát hiện mã bị đứng ngầm (*Silent Stale*) trước khi tự động hóa, và cấp bảng thật cho màn hình **Data Quality & Operations** của QuantVision / Streamlit.

- **Phạm vi file:**
  - [dbt/dbt_project.yml](../dbt/dbt_project.yml): khai báo thư mục `ops` (`+enabled: "{{ target.name != 'smoke' }}"`, `+schema: ops`, `+materialized: table`, `+tags: [ops]`).
  - `dbt/models/bronze/sources.yml`: Layer A freshness ở mức dataset (có fallback `var('lake_root', '/data/lake')`).
  - `dbt/models/ops/`: `ops_symbol_freshness.sql`, `ops_quality_summary.sql`, `schema.yml` (theo [gold-plan.md](../docs/dbt/gold-plan.md)).
  - `dbt/tests/assert_no_stale_active_symbols.sql`: Layer B bắt mã active đứng ngầm.
  - `scripts/check_idempotency.py`: tự động hóa kiểm 2 lượt full + 1 lượt incremental khớp từng khóa/bảng (phục vụ mục A1–A3 trong [todo.md](todo.md)).
  - `tests/integration/test_dbt_silver.py`, `tests/integration/test_dbt_gold_and_freshness.py` và cập nhật [.github/workflows/ci.yml](../.github/workflows/ci.yml).
- **Tiêu chí nghiệm thu (DoD):**
  - [ ] `dbt build --target smoke` vẫn cô lập sạch (`PASS=1`).
  - [ ] Fixture động chứng minh bắt được **1 mã stale ngầm** dù toàn bảng vẫn có mã mới.
  - [ ] `check_idempotency.py` xác nhận `0` dòng lệch giữa 2 lượt full và kiểm soát sai số số thực trên lượt incremental.
  - [ ] CI GitHub Actions chạy đủ `Bronze + Silver + Gold + Ops + Unit Tests` offline 100% xanh.

---

### Chặng 2 · PostgreSQL Serving & Write–Audit–Publish (WAP)

**Mục tiêu:** Chuyển từ đọc file DuckDB cục bộ sang công bố dữ liệu có phiên bản (`release_id`) vào PostgreSQL `serving`, đảm bảo người đọc luôn thấy trọn một phiên bản nhất quán kể cả khi lượt ghi mới gặp lỗi giữa chừng.

- **Phạm vi file:**
  - `sql/serving/`: migration DDL cho bảng dữ liệu theo `release_id`, bảng con trỏ `serving_releases`, các view phiên bản hiện hành (`serving.v_*` / `serving.pipeline_health`) và `ALTER DEFAULT PRIVILEGES` cấp `SELECT` cho `crypto_quant_reader`.
  - `src/load/`: CLI xuất Gold + Ops từ DuckDB → bảng staging PostgreSQL → kiểm đếm dòng/khóa/checksum → cập nhật `release_id` hiện hành trong **1 transaction**, chặn lượt cũ ghi đè lượt mới, hỗ trợ rollback về `release_id` trước đó.
  - Nối lớp đọc của [infra/runtime/ui.py](../infra/runtime/ui.py) / [web/](../web/) sang `serving` bằng đúng credential `crypto_quant_reader` (không chạm `owner.env`, `state` hay `airflow_meta`).
- **Tiêu chí nghiệm thu (DoD — đã kiểm chứng trên PostgreSQL 16 cô lập & container E2E):**
  - [x] Giả lập lỗi giữa bảng giá và bảng `screener_score`: reader vẫn thấy trọn vẹn cả hai bảng của `release_id` cũ (`test_serving_wap_postgres.py`).
  - [x] Retry cùng `release_id` không nhân đôi khóa; gửi `release_id` cũ hơn bị từ chối (`StaleReleaseError`), đổi payload cùng `release_id` đã công bố bị chặn (`ReleaseCollisionError`).
  - [x] Test quyền chứng minh `crypto_quant_reader` đọc được toàn bộ 15 view `serving`, bị từ chối `INSERT`/`UPDATE`/`DELETE`/`CREATE` và bị từ chối đọc schema `state`.
  - [x] Rollback về release trước hoạt động chỉ qua cập nhật con trỏ (`rollback_scope`), không cần chạy lại ingestion hay dbt.

---

### Chặng 3 · Điều phối 4 Airflow DAGs trên Shared Platform

**Mục tiêu:** Bọc luồng **Ingest → Audit Bronze → dbt → WAP Publish** đã ổn định ở Chặng 1–2 thành 4 DAG mỏng chạy qua `BudgetDockerOperator` trong giới hạn `platform_memory` dùng chung với LapLapTech.

- **Phạm vi file (4 file khung đã tạo sẵn trong `infra/dags/`):**
  1. [crypto_quant_batch_hourly.py](../infra/dags/crypto_quant_batch_hourly.py) (`5 * * * *` UTC, `paused`): cố định cutoff giờ UTC → `cli hourly` → `audit` → `dbt build --select +tag:hourly` → WAP publish giờ (`asset_baseline_7d`, `fact_price_1h`, `feature_orderflow_1h`).
  2. [crypto_quant_batch_daily.py](../infra/dags/crypto_quant_batch_daily.py) (`15 0 * * *` UTC, `paused`): `defillama_snapshot import-pending` → `cli daily` → kiểm đủ đầu vào 1h → `dbt build --select +tag:daily tag:ops` → WAP publish ngày (`screener_score`, `insight_sector`, `ops_*`).
  3. [crypto_quant_watchdog.py](../infra/dags/crypto_quant_watchdog.py) (`30 * * * *` UTC, `paused`): đọc trạng thái run, `ops_symbol_freshness`, `main_audit` và tuổi release Serving; cảnh báo sự cố một lần (không tự sửa watermark).
  4. [crypto_quant_maintenance.py](../infra/dags/crypto_quant_maintenance.py) (`0 2 * * *` UTC, `paused`): kiểm dung lượng, backup và diễn tập khôi phục trên bản sao, nhường writer lock cho lượt `02:05 UTC`.
- **Ràng buộc bắt buộc (theo [airflow-example.md](airflow-web/airflow-example.md) & [airflow-web/todo.md](airflow-web/todo.md)):**
  - Mọi operator dùng `BudgetDockerOperator`, `log_opts_max_size="10m"`, `log_opts_max_file="3"`, `TZ="UTC"`, `template_ext = ()`, `do_xcom_push=False`.
  - Đăng ký stage ngân sách trong `resources.json` của `airflow-platform` trước khi chạy thật; giữ `is_paused_upon_creation=True`, `catchup=False`, `max_active_runs=1`.
  - Chạy kiểm chứng theo đúng 8 bước trong [tasks/airflow-web/todo.md](airflow-web/todo.md) trước khi quyết định mở lịch.

---

### Chặng 4 (Phase 2) · Streaming Radar nến 5 phút & Redpanda

**Mục tiêu:** Phát hiện bất thường giá/khối lượng ngay khi nến 5 phút đóng, đối chiếu trực tiếp với `asset_baseline_7d` do nhánh Batch công bố ở Chặng 2–3.

- **Phạm vi file:**
  - `src/streaming/`: Binance WebSocket 5m consumer (chỉ lấy nến đã đóng) → Redpanda topic → Detector tính z-score so với `asset_baseline_7d` → upsert `serving.realtime_alerts` theo khóa `(symbol, bar_ts, signal_type)` + đẩy bản ghi lỗi sang DLQ trước khi commit offset.
  - Bật nguồn dữ liệu thật cho màn hình Radar 5 phút trên Dashboard (đảm bảo trần RAM không vượt ngân sách `airflow-platform` khi bật Redpanda `768 MiB`).
- **Tiêu chí nghiệm thu (DoD):**
  - [ ] Replay cùng sự kiện 5 phút không sinh cảnh báo trùng.
  - [ ] Bản ghi lỗi schema/JSON đi vào DLQ và không chặn tiến trình tiêu thụ.

---

## 4. Việc vận hành & tài liệu làm song song

- [ ] **Chụp DefiLlama hằng ngày:** Nếu cần `screener_score` có nhóm `RANKED` (`FRESH`, tuổi ≤ 1 ngày) trong lúc Docker/Airflow tắt, chạy [defillama_snapshot.py](../src/ingestion/defillama_snapshot.py) mỗi ngày UTC (xem bản mẫu [scripts/defillama_task.ps1](../scripts/defillama_task.ps1) và [docs/ingestion_design.md](../docs/ingestion_design.md#chụp-defillama-khi-docker-tắt)). Về dài hạn, đưa tác vụ chụp `00:15 UTC` lên host luôn bật để tránh gap khi tắt máy cá nhân.
- [ ] **Đồng bộ [README.md](../README.md):** Cập nhật bảng số liệu trang chủ từ mốc `12/12` (`53.177` dòng) lên mốc `24/12` (`68.491` dòng, Gold 10 bảng + `fundamental_freshness` + `main_audit`) và gắn liên kết tới lộ trình này khi chốt PR kế tiếp.
- [ ] **Hoàn thiện mục C trong [tasks/plan.md](plan.md):** Chốt chế độ replay `point_in_time` (tách khỏi replay theo ngày sự kiện) nếu mở rộng sang backtest lịch sử.
