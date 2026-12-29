# Checklist sau PR #30

Theo [kế hoạch](plan.md). Các bước dưới đây dành cho lần triển khai tiếp theo.

## A · Bằng chứng

- [x] A1. Đối chiếu HISTORY với log từng lượt. Ghi rõ mốc Git, dữ liệu, UTC, phiên bản, invocation và phạm vi test ([HISTORY.md](../HISTORY.md), [báo cáo 27/12](../docs/reports/data-quality-warnings-review-2026-12-27.md)).
- [x] A2. Kiểm thử lệch invocation, thiếu node và tráo ID giữ nguyên tổng (`verify_invocation_integrity` trong [scripts/check_idempotency.py](../scripts/check_idempotency.py) & [test_dbt_gold_and_freshness.py](../tests/integration/test_dbt_gold_and_freshness.py)). Cả ba ca đều bị phát hiện.
- [x] A3. Trên bản sao có `DUCKDB_PATH`, `lake_root`, target và log riêng, chạy hai lần `dbt build --full-refresh` độc lập và một lần `dbt build` incremental (`run_idempotency_check`). Xác nhận nguồn không đổi và 0 sai khác theo khóa.
- [x] **Điểm dừng A**. Đã tự động hóa kiểm chứng artifact, checksum nguồn và tính bất biến 2 full + 1 incremental.

## B · Beta

- [x] B1. Tái hiện ca ALT với 20 cặp và một ngày chỉ BTC có lợi suất. Thêm ca thiếu BTC, 19 cặp, 0 cặp và phương sai bằng 0 (bắt thêm lỗi `NaN` của DuckDB `corr()` khi `var_btc = 0`).
- [x] B2. Sửa tập ngày dùng chung (`filter`) và guard `isnan`/`[-1, 1]` trong `fact_sector_correlation`. Chạy `dbt test --select test_type:unit` trên target cô lập (`10/10 PASS`). Kiểm beta = 2, alpha = 0 khớp tuyệt đối trên fixture.
- [x] B3. Chạy `dbt build --select fact_sector_correlation+` (`75/75 PASS`) trên bản sao có đủ upstream. So từng mã (`50/50`) và tổng ngành (`5/5`) với DB gốc: `0` dòng lệch, `0 NaN`.
- [x] **Điểm dừng B**. Không mất mã. Toàn bộ 50 mã đủ cặp giữ nguyên kết quả, các ca thiếu cặp / `var_btc = 0` / thiếu BTC trả kết quả chuẩn.

## C · Replay theo thời điểm

- [ ] C1. Chốt định nghĩa dữ liệu khả dụng, lập bảng độ phủ Raw và phiên bản mapping theo nguồn tại cutoff 13/12/2026 04:00 UTC.
- [ ] C2. Thử một mã với hai phiên bản giá, bản sửa đến muộn, thay đổi mapping và một snapshot DeFi nhận sau cutoff. So từng khóa tại ba mốc thời gian.
- [ ] C3. Mở rộng khi C2 đạt. So hai lần replay cùng cutoff sau khi thêm bản ghi tương lai. Kiểm khóa, điểm, thứ hạng, trạng thái thiếu và watermark nguồn.
- [ ] **Điểm dừng C**. Kết quả quá khứ bất biến, liệt kê được khoảng thiếu bằng chứng. Chưa công bố nếu còn dữ liệu vượt cutoff.

---

## Kế hoạch các chặng tiếp theo (cập nhật 27/12/2026 sau PR #39)

### Chặng 1 · Đóng gói PR Dashboard Preview + Fix Beta BTC *(Đã merge)*
- [x] Rà diff, chạy `ruff` + `pytest` + `dbt build` và merge vào `main` (PR #35–#36).

### Chặng 2 · Freshness 2 lớp, Ops Models & CI Integration Tests *(Đã hoàn tất)*
- [x] Tạo `dbt/models/bronze/sources.yml` (Layer A dataset-level freshness).
- [x] Triển khai `dbt/models/ops/`: `ops_symbol_freshness.sql`, `ops_quality_summary.sql`, `schema.yml` và `dbt/tests/assert_no_stale_active_symbols.sql` (Layer B bắt Silent Stale Symbol).
- [x] Viết [scripts/check_idempotency.py](../scripts/check_idempotency.py) (đối soát 2 lượt full + 1 lượt incremental khớp từng khóa/bảng) và hoàn thành mục A1–A3.
- [x] Bổ sung [test_dbt_silver.py](../tests/integration/test_dbt_silver.py) và [test_dbt_gold_and_freshness.py](../tests/integration/test_dbt_gold_and_freshness.py) (đã kiểm chứng local `150 passed, 4 skipped`).
- [ ] Xác nhận GitHub Actions chạy xanh đủ Bronze, Silver, Gold, Ops & unit tests trên commit phát hành chứa các fixture mới.

### Chặng 3 · Serving Layer & Write–Audit–Publish (WAP) sang PostgreSQL *(Đã hoàn tất & merge)*
- [x] Viết migration DDL trong `sql/serving/` theo phiên bản `release_id`, 15 view phiên bản hiện hành và cấp quyền `SELECT` mặc định cho `crypto_quant_reader`.
- [x] Triển khai `src/load/` (xuất Gold DuckDB + Ops → staging PostgreSQL → đối soát số dòng/khóa/tổng → atomic swap `release_id` trong 1 transaction, chặn release cũ ghi đè, hỗ trợ rollback `<1s`).
- [x] Nối [infra/runtime/ui.py](../infra/runtime/ui.py) và [web/](../web/) đọc trực tiếp `serving.*` qua `crypto_quant_reader`, kiểm thử bằng `AppTest`, Playwright E2E và Postgres cô lập.

### Chặng 4 · Điều phối Airflow (6 DAG) và vận hành trên platform dùng chung
- [x] Triển khai đủ 6 DAG `crypto_quant_*` dùng `BudgetDockerOperator` ([P3 Compact](../docs/compact.md) chạy tay 9 task mỗi DAG batch, cấu hình mặc định gồm [Cosmos P2](../docs/airflow_orchestration_design.md), 10 task Hourly và 13 task Daily, History riêng cho DefiLlama 90 ngày, `publish_hourly`/`publish_daily`, `watchdog --check-serving`, `maintenance` SHA-256).
- [x] Hoàn tất [diễn tập P4 trên bản sao cô lập 4 GiB / 2 CPU](../docs/rehearsal-p4-20261229.md): chặn writer trùng, tiêm lỗi giữa publish, rollback, backup SHA-256 / sửa 1 byte, `pg_dump | pg_restore` MD5 (`41,81s`), chạy Hourly/Daily kèm tải API (`1,56 GiB` đỉnh, `0` OOM, `14/14` view khớp kho gốc).
- [ ] Chạy nghiệm thu tự động liên tục 24–48h có scheduler thật trên VM đích (nới CPU burst cho `web`/`warehouse` để loại độ trễ cold cache `11–13s`).

### Chặng 5 · Batch + Kafka
- [x] [P5 · Thử Claim-Check sau Raw](batch-kafka-plan.md) trên đích cô lập, đối soát và [đo tài nguyên](../docs/batch-runtime-20261228.md).
- [ ] Đo nhiều lượt Hourly trên cùng hạ tầng, tách thời gian nạp, audit, Cosmos và công bố. Kiểm p95 và bộ nhớ khả dụng trước khi bật lịch.

### Chặng 6 · Phase 3 — Cloud Promotion & Chụp DefiLlama liên tục
- [ ] Tách tác vụ chụp DefiLlama `00:15 UTC` lên host luôn bật để không mất ngày snapshot khi tắt máy cá nhân; đưa Storage/Postgres lên Cloud và chốt Case Study với số đo p95 thật.
