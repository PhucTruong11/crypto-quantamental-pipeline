# Checklist sau PR #30

Theo [kế hoạch](plan.md). Các bước dưới đây dành cho lần triển khai tiếp theo.

## A · Bằng chứng

- [ ] A1. Đối chiếu HISTORY với log từng lượt. Ghi rõ mốc Git, dữ liệu, UTC, phiên bản, invocation và phạm vi test.
- [ ] A2. Kiểm thử lệch invocation, thiếu node và tráo ID giữ nguyên tổng. Cả ba ca phải bị phát hiện.
- [ ] A3. Trên bản sao có `DUCKDB_PATH`, `lake_root`, target và log riêng, chạy hai lần `dbt build --full-refresh` độc lập và một lần `dbt build` incremental. Xác nhận nguồn không đổi và lưu sai khác theo khóa.
- [ ] **Điểm dừng A**. Truy được từng kết luận về đúng artifact. Không gán log mới cho lượt cũ.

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

## Kế hoạch các chặng tiếp theo (Plan hôm sau · cập nhật 24/12/2026)

### Chặng 1 · Đóng gói PR Dashboard Preview + Fix Beta BTC
- [ ] Rà diff working tree (`dashboard/`, `infra/runtime/ui.py`, `fact_sector_correlation.sql`, `unit_tests.yml`, `tasks/`), chạy full `ruff check .` + `pytest -q` + `dbt build --select fact_sector_correlation+`.
- [ ] Tạo nhánh `dev-dashboard-beta`, commit tách nhóm gọn, mở PR lên `main` và đợi đủ 3 job CI (`Python & dbt`, `Docker runtime`, `Secrets`).

### Chặng 2 · Freshness 2 lớp, Ops Models & CI Integration Tests (PR 4 dbt)
- [ ] Tạo `dbt/models/bronze/sources.yml` (Layer A dataset-level freshness, `enabled: target.name != 'smoke'`, fallback `var('lake_root', '/data/lake')`).
- [ ] Triển khai `dbt/models/ops/`: `ops_symbol_freshness.sql`, `ops_quality_summary.sql`, `schema.yml` và `dbt/tests/assert_no_stale_active_symbols.sql` (Layer B bắt Silent Stale Symbol).
- [ ] Viết `scripts/check_idempotency.py` (đối soát 2 lượt full + 1 lượt incremental khớp từng khóa/bảng) và hoàn thành mục A1–A3.
- [ ] Bổ sung `tests/integration/test_dbt_silver.py` và `tests/integration/test_dbt_gold_and_freshness.py` (offline fixture) rồi nối vào `.github/workflows/ci.yml`.

### Chặng 3 · Serving Layer & Write–Audit–Publish (WAP) sang PostgreSQL
- [ ] Viết migration DDL trong `sql/serving/` theo phiên bản `release_id`, view phiên bản hiện hành và cấp quyền `SELECT` mặc định cho `crypto_quant_reader`.
- [ ] Triển khai `src/load/` (xuất Gold DuckDB + Ops → staging PostgreSQL → đối soát số dòng/khóa/tổng → atomic swap `release_id` trong 1 transaction, chặn release cũ ghi đè, hỗ trợ rollback).
- [ ] Nối [infra/runtime/ui.py](../infra/runtime/ui.py) đọc trực tiếp `serving.*` qua `crypto_quant_reader` (thêm `serving.pipeline_health`), kiểm thử bằng `AppTest` + Postgres cô lập (p95 < 2s).

### Chặng 4 · Điều phối Airflow (4 DAG) & Vận hành trên Shared Platform
- [ ] Thực hiện theo checklist chi tiết tại [tasks/airflow-web/todo.md](airflow-web/todo.md) (4 DAG `paused`: `crypto_quant_batch_hourly`, `crypto_quant_batch_daily`, `crypto_quant_watchdog`, `crypto_quant_maintenance`, kiểm soát writer lock và trần RAM dùng chung với LapLapTech).

### Chặng 5 · Phase 2 — Streaming Radar nến 5 phút (tách khỏi đợt batch)
- [ ] Triển khai `src/streaming/` (Binance WebSocket 5m → Redpanda → Anomaly Detector đối chiếu `asset_baseline_7d` → upsert `serving.realtime_alerts` + DLQ trước khi commit offset) và bật tab Radar live.

### Chặng 6 · Phase 3 — Cloud Promotion & Chụp DefiLlama liên tục
- [ ] Tách tác vụ chụp DefiLlama `00:15 UTC` lên host luôn bật để không mất ngày snapshot khi tắt máy cá nhân; đưa Storage/Postgres lên Cloud và chốt Case Study với số đo p95 thật.
