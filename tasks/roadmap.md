# Roadmap QuantVision · từ batch local đến vận hành và nghiên cứu

[Kế hoạch kiểm chứng Gold](plan.md) · [Checklist sau PR #30](todo.md) · [Kế hoạch Airflow & Web](airflow-web/plan.md) · [Kế hoạch DAG & Cẩm nang Airflow](airflow-web/dag-plan-and-guide.md) · [Airflow mẫu](airflow-web/airflow-example.md)

**Quyết định ngày 27/12/2026, sau PR #39.** Thử Oracle Cloud Infrastructure (OCI) trước để duy trì thu thập 24/7 với mục tiêu 0 USD tiền hạ tầng. AWS Lightsail là phương án thay thế có ngân sách. Chỉ một nơi được ghi dữ liệu chính. Xem [chi phí và tiêu chí chọn host](../docs/deployment.md#4-cloud-staging--phase-3-dự-kiến).

**Việc tiếp theo** là đo dung lượng và kiểm chứng phục hồi trên bản sao, đồng thời thử luật Radar bằng fixture. Xem [kế hoạch S1–S4](phase2-streaming-plan.md) và [hai nhánh Harness](../docs/ai_ml_harness.md). Mốc tuần/tháng dưới đây tính từ lúc bắt đầu, có thể thay đổi theo kết quả thử. Tài liệu không xác nhận lịch đang mở hay cloud đã chạy.

## Theo dõi hai cảnh báo dữ liệu (đã đối soát 27/12/2026)

Hai cảnh báo vẫn mở theo chủ đích (`severity=warn`) để minh bạch dữ liệu — **đã đối soát bằng chứng Raw & kho pending** tại [báo cáo rà soát 27/12](../docs/reports/data-quality-warnings-review-2026-12-27.md). Không tăng ngưỡng hoặc điền dữ liệu để làm xanh kiểm thử.

| Cảnh báo | Nơi kiểm tra | Kết luận đối soát (27/12/2026) & hướng giữ tiếp |
|---|---|---|
| `15 / 17.982` cặp giá ngày Binance/OKX lệch `> 1%` (`12` METIS, `2` TRX, `1` ZK; gồm `RECENT`: METIS `26/12` `5,731%` và `24/12` `1,034%`) | `main_audit.assert_binance_okx_close_diff`, test [giá liên sàn](../dbt/tests/assert_binance_okx_close_diff.sql) | **Đã xác nhận không có lỗi mapping/UTC/ingestion:** Raw SHA-256 hai sàn khớp 100%, rollup 24 nến `1h` Binance khớp tuyệt đối `1d`, thanh khoản `METIS-USDT` trên OKX mỏng hơn `8×–15×` quanh mốc đóng `00:00 UTC`. Giữ Binance làm nguồn chính và giữ cảnh báo minh bạch. |
| `18` ngày thiếu snapshot DefiLlama thực thu (`06–11/12`, `13–23/12`, `25/12`) | `main_audit.assert_defillama_snapshot_gaps`, test [khoảng trống snapshot](../dbt/tests/assert_defillama_snapshot_gaps.sql) | **Đã kiểm kê kho Raw (`32` tệp / `5` ngày thu thực) & pending (`0` tệp chờ nhập):** không tồn tại bản thu hợp lệ cho 18 ngày đã tắt máy. Giữ `NULL`/gap, tách riêng khỏi `fact_defillama_history` 90 ngày, phòng ngừa gap mới qua [defillama_task.ps1](../scripts/defillama_task.ps1) hoặc Cloud 24/7. |

---

## 1. Hiện trạng local sau PR #39 và phần đang bổ sung ngày 27/12/2026

| Thành phần | Trạng thái | Ghi chú thực tế |
|---|---|---|
| **Ingestion** ([src/ingestion/](../src/ingestion/)) | Đã triển khai & nghiệm thu | Binance `1h`/`1d`, OKX `1d`, DefiLlama bulk + [defillama_snapshot.py](../src/ingestion/defillama_snapshot.py) + lịch sử hồi cứu 90 ngày [defillama_history.py](../src/ingestion/defillama_history.py) (PR #38) + `revenue_*` âm cho L2. |
| **dbt Bronze / Silver / Gold / Ops** ([dbt/models/](../dbt/models/)) | Đã triển khai & nghiệm thu | Đủ Bronze (4), Silver (6 + SCD2), Gold (11 gồm `fact_defillama_history`), Ops (2) & Freshness 2 lớp (`403/405` PASS, `2` cảnh báo minh bạch `main_audit`, `0` lỗi). |
| **Airflow DAGs + Cosmos** ([infra/dags/](../infra/dags/)) | Đã kiểm chứng local | 6 DAG dùng `BudgetDockerOperator`. Hourly và Daily dùng Cosmos. History công bố riêng. Watchdog, Maintenance và Platform Check hỗ trợ vận hành. |
| **UI Serving & Preview** ([dashboard/](../dashboard/), [web/](../web/)) | Đã triển khai & merge (PR #36) | Streamlit & QuantVision React 19/FastAPI đọc trọn 15 view `serving.*` qua `crypto_quant_reader` (`:3001`) hoặc preview Parquet (`:3000`). |
| **CI Silver/Gold & Idempotency** ([tests/integration/](../tests/integration/), [scripts/check_idempotency.py](../scripts/check_idempotency.py)) | Đã bổ sung | Đủ `test_dbt_bronze.py`, `test_dbt_silver.py`, `test_dbt_gold_and_freshness.py`, `test_freshness_ops.py`, `test_serving_wap_postgres.py` và `scripts/check_idempotency.py` (2 full + 1 incremental + phát hiện tráo `invocation_id`/node). |
| **Serving Loader (WAP)** ([src/load/](../src/load/), [sql/serving/](../sql/serving/)) | Đã triển khai & vận hành local | Đủ DDL `sql/serving/`, CLI WAP `migrate`/`publish`/`rollback`/`status`, kiểm chứng cô lập PG 16 và đã publish thật vào `warehouse-laplaptech` (`daily-20261227T040000Z-d27feb7a9d23`). |
| **Bộ sơ đồ C4 & Tài liệu** ([docs/diagrams/c4-suite/](../docs/diagrams/c4-suite/README.md)) | Đã hoàn thiện (PR #39) | Đủ 6 poster C4 SVG/PNG (`01`, `02`, `02a`, `02b`, `03`, `04`) + `05-wap-sequence-and-erd.md` gắn vào `README.md`. |
| **Streaming Radar 5m** ([tasks/phase2-streaming-plan.md](phase2-streaming-plan.md)) | Đã chốt kế hoạch (`src/streaming/` chưa code) | Phase 2 (Binance WS 5m → Redpanda → Detector → `serving.realtime_alerts` + DLQ + outbox webhook). |

---

## 2. Thứ tự thực hiện và phụ thuộc

Các mã P0–P7 dưới đây là thứ tự công việc. Trong [yêu cầu ban đầu](../docs/requirements.md), Phase 1 là batch, Phase 2 là streaming, Phase 3 là cloud. S1–S4 chỉ các bước của Radar.

| Mốc dự kiến | Bàn giao | Điều kiện chuyển bước |
|---|---|---|
| P0 · Tuần 1 | Đối soát cùng cutoff UTC, đo dung lượng, thử restore, bắt đầu lưu phiên bản để [replay](plan.md) | Khôi phục riêng lake, state và Serving, so khóa, checksum, watermark và con trỏ. Ghi rõ khoảng nào thiếu bằng chứng lịch sử |
| P1 · Tuần 2–3 | [Radar 5m](phase2-streaming-plan.md) từ fixture đến thử trên dữ liệu thật có giới hạn | Replay không nhân đôi khóa hoặc yêu cầu gửi. Đứt mạng bù được nến đóng. Đối soát cả nến không phát tín hiệu |
| P2 · Tuần 4–5 | [Staging và chuyển host](../docs/deployment.md) trên OCI, dự toán AWS song song | Đo 24–48 giờ, phục hồi thành công, chốt ngân sách và quyền mở lịch. Nếu Radar chưa đạt, chỉ đưa batch và web lên trước |
| P3 · Tháng 2 | Copilot đọc Serving, bộ câu hỏi có đáp án chuẩn | Đạt kiểm quyền, nguồn, độ chính xác và hạn mức chi phí. Nếu chưa đạt, giữ truy vấn mẫu nội bộ |
| P4 · Tháng 2–3 | Research Lab, báo cáo độ phủ và giá trị dự báo của từng nhân tố | Thêm bản sửa tương lai không đổi kết quả quá khứ. Chốt tập mã, thời điểm khả dụng và baseline trước khi mở tập test |
| P5 · Tháng 3–4 | Thử dự báo 24h qua nhiều cửa sổ thời gian | Tái lập được từng lần thử và so với baseline ngoài mẫu sau phí. Kết quả yếu vẫn lưu báo cáo |
| P6 · Tháng 4–5 | Chạy dự báo song song để quan sát, theo dõi dữ liệu và sai số | Chỉ đưa model đạt tiêu chí đã chốt sang chạy thử. Thử quay về bản trước và tắt dự báo độc lập với dashboard |
| P7 · Tháng 5–6 | So sánh Radar 1m/5m/15m, mở rộng Copilot theo lỗi đo được | Đo độ trễ, cảnh báo sai và chi phí trên cùng tập sự kiện. Giữ 5m và một agent nếu phương án mới không cải thiện |

```mermaid
flowchart LR
    A["P0 · Phục hồi và phiên bản"] --> B["P1 · Radar 5m"]
    A --> C["P2 · Staging batch và web"]
    B -.->|Chỉ bật nếu đạt S4| C
    C --> D["P3 · Copilot đọc Serving"]
    A -->|Replay đúng thời điểm| E["P4 · Nghiên cứu nhân tố"]
    E --> F["P5 · Backtest"] --> G["P6 · Chạy thử model"]
    C --> G
    B --> H["P7 · Đánh giá mở rộng"]
    D --> H
```

P3 có thể thử bằng fixture ngay khi hợp đồng Serving ổn định. P4–P5 cần bằng chứng dữ liệu đã có tại thời điểm ra quyết định. Cloud giúp tích lũy bằng chứng từ ngày bắt đầu chạy. Các khoảng thiếu trước đó vẫn phải được công bố.

## 3. Các chặng nền tảng và việc còn mở

Các chặng 1–3 ghi lại kế hoạch và bằng chứng local. Đối chiếu [HISTORY](../HISTORY.md), trạng thái Git và CI đúng phiên bản trước khi phát hành. Các tệp test đang bổ sung trong workspace cần được kiểm lại trên commit phát hành.

### Chặng 1 · Freshness 2 lớp, Ops Models & CI Silver/Gold

**Mục tiêu:** Khóa hồi quy tự động cho Silver/Gold trên CI, phát hiện mã bị đứng ngầm (*Silent Stale*) trước khi tự động hóa, và cấp bảng thật cho màn hình **Data Quality & Operations** của QuantVision / Streamlit.

- **Phạm vi file:**
  - [dbt/dbt_project.yml](../dbt/dbt_project.yml): khai báo thư mục `ops` (`+enabled: "{{ target.name != 'smoke' }}"`, `+schema: ops`, `+materialized: table`, `+tags: [ops]`).
  - `dbt/models/bronze/sources.yml`: Layer A freshness ở mức dataset (có fallback `var('lake_root', '/data/lake')`).
  - `dbt/models/ops/`: `ops_symbol_freshness.sql`, `ops_quality_summary.sql`, `schema.yml` (theo [gold-plan.md](../docs/dbt/gold-plan.md)).
  - `dbt/tests/assert_no_stale_active_symbols.sql`: Layer B bắt mã active đứng ngầm.
  - `scripts/check_idempotency.py`: tự động hóa kiểm 2 lượt full + 1 lượt incremental khớp từng khóa/bảng (phục vụ mục A1–A3 trong [todo.md](todo.md)).
  - `tests/integration/test_dbt_silver.py`, `tests/integration/test_dbt_gold_and_freshness.py` và cập nhật [.github/workflows/ci.yml](../.github/workflows/ci.yml).
- **Tiêu chí nghiệm thu (DoD — đã hoàn tất):**
  - [x] `dbt build --target smoke` vẫn cô lập sạch (`PASS=1`).
  - [x] Fixture động chứng minh bắt được **1 mã stale ngầm** dù toàn bảng vẫn có mã mới (`test_freshness_ops.py` & `test_dbt_gold_and_freshness.py`).
  - [x] `scripts/check_idempotency.py` xác nhận `0` dòng lệch giữa 2 lượt full và kiểm soát sai số số thực (`<= 1e-9`) trên lượt incremental, đồng thời phát hiện lệch/thiếu/tráo `invocation_id`.
  - [ ] Xác nhận GitHub Actions chạy đủ Bronze, Silver, Gold, Ops và unit test trên commit chứa các fixture vừa bổ sung. Kết quả local và CI từ commit cũ được ghi riêng.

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

Năm DAG có lịch và một [DAG kiểm tra thủ công](../infra/dags/crypto_quant_platform_check.py). Lịch dưới đây là cấu hình UTC. Trạng thái thực tế phụ thuộc scheduler và pause từng DAG.

1. [Hourly](../infra/dags/crypto_quant_batch_hourly.py) · `5 * * * *` · Nạp nến đóng, audit, freshness, Cosmos, test, làm mới Ops rồi công bố Hourly.
2. [Daily](../infra/dags/crypto_quant_batch_daily.py) · `15 0 * * *` · Nhập snapshot chờ, nạp ngày, audit, freshness, Cosmos và test rồi công bố Daily.
3. [Watchdog](../infra/dags/crypto_quant_watchdog.py) · `30 * * * *` · Kiểm Ops và tuổi bản công bố qua reader, không sửa watermark.
4. [History](../infra/dags/crypto_quant_defillama_history.py) · `45 1 * * *` · Tải 119 ngày, kiểm 90 ngày và công bố riêng sau khi giá D−1 sẵn sàng.
5. [Maintenance](../infra/dags/crypto_quant_maintenance.py) · `0 2 * * *` · Kiểm dung lượng, sao lưu catalog và kiểm kê. Cần thử phục hồi cả database và lake trước khi lên cloud.

- **Ràng buộc bắt buộc (theo [airflow-example.md](airflow-web/airflow-example.md) & [airflow-web/todo.md](airflow-web/todo.md)):**
  - Mọi operator dùng `BudgetDockerOperator`, `log_opts_max_size="10m"`, `log_opts_max_file="3"`, `TZ="UTC"`, `template_ext = ()`, `do_xcom_push=False`.
  - Đăng ký stage ngân sách trong `resources.json` của `airflow-platform` trước khi chạy thật; giữ `is_paused_upon_creation=True`, `catchup=False`, `max_active_runs=1`.
  - Chạy kiểm chứng theo đúng 8 bước trong [tasks/airflow-web/todo.md](airflow-web/todo.md) trước khi quyết định mở lịch.

---

### Chặng 4 (Phase 2) · Streaming Radar nến 5 phút & Redpanda

> Kế hoạch triển khai chi tiết (cây thư mục, hợp đồng DDL/RBAC, luồng vận hành, 4 lát cắt S1–S4 & DoD): [tasks/phase2-streaming-plan.md](phase2-streaming-plan.md) · [Thiết kế Kafka/Redpanda](../docs/kafka_streaming_design.md).

**Mục tiêu:** Phát hiện bất thường giá/khối lượng ngay khi nến 5 phút đóng, đối chiếu trực tiếp với `asset_baseline_7d` do nhánh Batch công bố ở Chặng 2–3.

- **Phạm vi file:**
  - `src/streaming/` dự kiến nhận nến đóng 5m → Redpanda → kiểm baseline và bốn luật RVOL → ghi `state.realtime_alerts` theo khóa `(symbol, bar_ts, alert_type)` cùng outbox. Dashboard đọc view `serving.realtime_alerts`. Lỗi dữ liệu cần xác nhận ghi DLQ trước khi commit offset.
  - Bật nguồn dữ liệu thật cho màn hình Radar 5 phút trên Dashboard (đảm bảo trần RAM không vượt ngân sách `airflow-platform` khi bật Redpanda `768 MiB`).
- **Tiêu chí nghiệm thu (DoD):**
  - [ ] Replay cùng sự kiện 5 phút không sinh cảnh báo trùng.
  - [ ] Bản ghi lỗi schema/JSON đi vào DLQ và không chặn tiến trình tiêu thụ.

---

## 4. Việc vận hành & mở rộng còn mở

- [ ] **Chụp DefiLlama hằng ngày / lên host 24/7:** duy trì [defillama_snapshot.py](../src/ingestion/defillama_snapshot.py) qua [scripts/defillama_task.ps1](../scripts/defillama_task.ps1) khi chạy local hoặc đưa lên Phase 3 Cloud để không phát sinh thêm khoảng trống snapshot mới.
- [ ] **Nghiệm thu chạy tự động 24–48h & đo SLA/p95:** bật lịch thật 4 DAG trên Docker để đo p95 `/api/dashboard`, thời gian từng task và mức RAM thực tế trên trần `8,192 MiB`.
- [x] **Đồng bộ [README.md](../README.md) & Bộ sơ đồ C4:** đã hoàn tất trong PR #39 (`6dfa5c5`).
- [ ] **Hoàn thiện mục C trong [tasks/plan.md](plan.md)** trước khi đánh giá lịch sử theo thời điểm hoặc backtest. Copilot tra cứu bản Serving hiện hành có thể thử độc lập.
