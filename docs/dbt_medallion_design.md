# dbt Medallion, Mô hình Dữ liệu & Data Quality: Thiết kế Chi tiết

> Phiên bản: 2.0 | Phạm vi: `dbt-duckdb` (dev/CI) + `dbt-bigquery` (prod) | Liên kết: [architecture.md](architecture.md) · [ingestion_design.md](ingestion_design.md) · [airflow_orchestration_design.md](airflow_orchestration_design.md)

> DuckDB local có [bốn view Bronze](bronze-implementation-guide.md) và `platform_probe`. Các lớp Silver, Gold, Serving và target BigQuery bên dưới là thiết kế. [Profile đang dùng](../dbt/profiles.yml) · [Quy ước dbt](dbt-development-guide.md) · [Mẫu Silver](silver-implementation-guide.md)

---

## 1. Tầm nhìn & Vai trò trong dự án (Project Vision)

Nếu **Ingestion** đưa dữ liệu sạch vào Lake và **Airflow** lo lịch chạy, thì **dbt** chính là "bộ não nghiệp vụ" biến các file Parquet thô thành các bảng phân tích Quantamental đáng tin cậy (Orderflow theo phiên, Capital Efficiency `Fee/TVL`, tách Alpha khỏi BTC-Beta, Screener xếp hạng trong ngành và `asset_baseline_7d` cấp cho nhánh Realtime).

**5 nguyên tắc vàng của tầng dbt trong dự án này:**
1. **Một bộ SQL, chạy 2 Engine (`DuckDB` dev/CI ↔ `BigQuery` prod):** Dùng macro + `adapter.dispatch` để chuyển môi trường chỉ bằng cờ `--target prod`, không sửa logic mô hình.
2. **Incremental thông minh kèm Hive Partition Pruning động:** Local bắt đầu bằng đối soát theo khóa. Partition pruning là mục tiêu tối ưu sau khi đo scan và kiểm backfill.
3. **Không bịa dữ liệu cho giá trị `NULL`:** Nhóm `Infra` / `Pay/Meme` vốn không có TVL/Fees; mọi tỷ số đi qua macro `safe_ratio` và gắn cờ minh bạch `RANKED` / `PARTIAL` / `NOT_RANKABLE`.
4. **Kim tự tháp Data Quality & Write–Audit–Publish (WAP):** Mọi model Gold bật `contract: {enforced: true}`; test mức `error` fail sẽ chặn bước xuất Serving (Dashboard giữ bản sạch cũ).
5. **Triệt tiêu khóa file `.duckdb` (Single-Writer Isolation):** Chỉ Airflow/dbt ghi vào `/data/duckdb/crypto_quant.duckdb`; sau khi test xanh mới xuất nguyên tử ra `gold_export/*.parquet` và upsert Postgres Serving cho Dashboard đọc.

---

## 2. Code hiện có và model dự kiến

[models/bronze](../dbt/models/bronze/) chứa SQL và YAML đã chạy. [macros](../dbt/macros/) chứa reader Parquet, `utc_date` và `safe_ratio`. [profiles.yml](../dbt/profiles.yml) cấu hình `dev` và `smoke`. Lineage bên dưới mô tả cả các model dự kiến của Silver và Gold.

## 3. Sơ đồ Lineage & Bảng Grain từng lớp Medallion

```mermaid
---
config:
  look: classic
---
flowchart LR
    subgraph BRZ["Bronze (External Parquet Views)"]
        B1["brz_ohlcv_1h"]
        B2["brz_ohlcv_1d"]
        B3["brz_okx_ohlcv_1d"]
        B4["brz_defillama_daily"]
    end

    subgraph SLV["Silver (Cleaned, Deduped, NUMERIC(38,18))"]
        S1["stg_ohlcv_1h (hourly)"]
        S2["stg_ohlcv_1d (daily)"]
        S3["stg_okx_ohlcv_1d"]
        S4["stg_protocol_fundamental"]
        SNAP["snap_dim_asset (SCD2)"]
    end

    subgraph GLD["Gold (Facts, Features & Business Marts)"]
        F1["fact_price_1h & feature_orderflow_1h (hourly)"]
        BASE["asset_baseline_7d (hourly -> Phase 2 Streaming)"]
        F2["fact_price_daily & feature_technical_daily"]
        F3["fact_protocol_fundamental (Fee/TVL, P/S)"]
        F4["fact_sector_correlation (Beta & Residual Alpha)"]
        M1["insight_sector (Tab 1)"]
        M2["screener_score (Tab 3)"]
    end

    B1 --> S1 --> F1
    F1 --> BASE
    B2 --> S2 --> F2
    B3 --> S3 -.->|"assert_binance_okx_close_diff"| F2
    S1 -.->|"assert_1h_reconciles_1d"| F2
    B4 --> S4 --> F3
    SNAP --> M1
    SNAP --> M2
    F2 --> F4 --> M1
    F1 --> M1
    F2 --> M2
    F3 --> M2
```

### Bảng đặc tả Grain & Chiến lược Materialization

| Tầng | Model | Materialization | Tag | Grain (Khoá tự nhiên) | Điểm kỹ thuật nổi bật |
|---|---|---|---|---|---|
| **Bronze** | `brz_ohlcv_1h`, `brz_ohlcv_1d`, `brz_okx_ohlcv_1d`, `brz_defillama_daily` | view | bronze | Khóa theo dataset bên dưới | Giữ Decimal, NULL và provenance của Parquet |
| **Silver** | `stg_ohlcv_1h`, `stg_ohlcv_1d`, `stg_okx_ohlcv_1d` | incremental dự kiến | silver | `(symbol, venue, interval, bar_ts)` | Nạp khóa mới hoặc receipt mới hơn, kể cả backfill mã mới |
| **Silver** | `stg_protocol_fundamental` | incremental dự kiến | silver | `(symbol, snapshot_dt)` | Tách status từng metric, giữ số 0/NULL và lịch sử mã inactive |
| **Snapshot** | `snap_dim_asset` | `snapshot` (`check`) | `daily` | `(symbol, dbt_valid_from)` | Lưu lịch sử đổi mã (`MATIC → POL`), đổi trạng thái `is_active` |
| **Gold** | `feature_orderflow_1h` | `incremental` (`delete+insert`) | `hourly` | `(symbol, bar_ts)` | `taker_buy_ratio`, `avg_trade_size_usd`, `session_bucket` (`Asia`/`Europe`/`US`), `is_missing` từ Time Spine |
| **Gold** | `asset_baseline_7d` | `table` | `hourly` | `(symbol)` | Tính `avg_vol_5m_equiv`, `std_vol_5m_equiv`, `avg_taker_buy_7d`, `vol_7d_std` đẩy sang Postgres cho Phase 2 Streaming |
| **Gold** | `fact_protocol_fundamental` | `incremental` (`delete+insert`) | `daily` | `(symbol, dt)` | `fee_tvl_ann`, `ps_fees_ann`, `ps_rev_ann` qua `safe_ratio`, gắn cờ `metric_status` |
| **Gold** | `fact_sector_correlation` | `table` | `daily` | `(sector_a, sector_b, as_of_dt)` + `(symbol, as_of_dt)` | Ma trận tương quan 30d giữa 5 ngành + `beta_vs_btc_30d` + **`residual_return = r_asset - beta * r_btc`** |
| **Gold** | `screener_score` | `table` (`contract: enforced`) | `daily` | `(symbol, as_of_dt)` | Xếp hạng Percentile trong cùng ngành theo 6 nhân tố + `data_completeness` + `RANKED`/`PARTIAL`/`NOT_RANKABLE` |
| **Gold** | `insight_sector` | `table` (`contract: enforced`) | `daily` | `(sector, as_of_dt)` | Tổng hợp TVL, Fees/Rev 30d, Taker Flow, hiệu ứng phiên Á–Âu–Mỹ, Residual Alpha theo ngành |

---

## 4. Chi tiết Kỹ thuật SQL Cốt lõi

### 4.1 Incremental Silver

[Mẫu Silver](silver-implementation-guide.md) định nghĩa điều kiện nạp theo khóa và receipt cho cả bốn nguồn. Chỉ giới hạn scan vào partition thay đổi khi đã có manifest bao phủ cả backfill/replay và đã đo kết quả ngang với full build.

### 4.2 Macro chia an toàn (`safe_ratio.sql`) & Cầu nối `asset_baseline_7d.sql`

- **`safe_ratio.sql`:** Trả `NULL` khi mẫu số `IS NULL` hoặc `<= 0` → không bao giờ crash chia 0 và không điền giả `0` làm sai lệch xếp hạng `Fee/TVL` hay `P/S`.
- **`asset_baseline_7d.sql` (Cầu nối Lambda giữa Batch và Phase 2 Streaming):**
  - Tính trên cửa sổ 168 giờ gần nhất (`7 ngày`) cho từng mã:
    - `avg_vol_5m_usd = avg(quote_asset_volume / 12.0)` (quy đổi trung bình mỗi nến `5m`)
    - `std_vol_5m_usd = stddev_samp(quote_asset_volume / 12.0)`
    - `avg_taker_buy_7d = avg(taker_buy_ratio)`
    - `hourly_ret_std_7d = stddev_samp(pct_return_1h)`
  - Được `publish_hourly_serving` upsert lên Postgres mỗi giờ để container `anomaly-detector` (Phase 2) đọc từ cache chỉ tốn `< 1 ms` thay vì phải truy vấn lịch sử 7 ngày trên mỗi nến `5m`.

---

## 5. Kim tự tháp Data Quality & Write–Audit–Publish (WAP)

| Cấp độ | Cơ chế dbt | Ví dụ cụ thể trong dự án | Hành động khi fail |
|---|---|---|---|
| **1. Freshness 24/7** | `dbt source freshness` | `raw_ohlcv_1h`: warn `90m`, error `180m`; `raw_defillama_daily`: warn `26h`, error `48h` | Cảnh báo Telegram / dừng `publish` |
| **2. Generic & Expression** | `schema.yml` + `dbt_utils` | `not_null`, `unique_combination_of_columns(symbol, bar_ts)`, `high >= greatest(open, close)`, `taker_buy_quote_vol <= quote_asset_volume` | `severity: error` chặn publish + ghi `store_failures` |
| **3. Singular Cross-Check** | `tests/assert_*.sql` | ① `assert_no_unclosed_candles`<br/>② `assert_no_stale_active_symbols`<br/>③ `assert_1h_reconciles_1d` (`sum(vol 24x1h)` vs `vol 1d < 1%`)<br/>④ `assert_binance_okx_close_diff` (`|close_bn - close_okx| < 1%`) | ①② = `error` chặn publish;<br/>③④ = `warn` ghi `store_failures` + alert P2 |
| **4. Data Contracts** | `contract: {enforced: true}` | Áp dụng cho mọi model Gold (`screener_score`, `insight_sector`, `asset_baseline_7d`) | Ngăn đổi tên/kiểu cột làm gãy Dashboard & Phase 2 Detector |
| **5. Unit Tests (CI)** | dbt native `unit_tests` | Test macro `safe_ratio`, `session_bucket`, dedupe `stg_ohlcv_1h`, xếp hạng `PARTIAL`/`NOT_RANKABLE` | Chạy mỗi PR trên DuckDB `:memory:`, không cần gọi mạng |

---

## 6. Chuyển đổi Local (`DuckDB`) → Cloud (`BigQuery`) & CI Idempotency

- **Độc lập Engine:**
  - `dev` / `ci`: `dbt-duckdb` đọc thẳng Parquet qua `read_parquet(..., hive_partitioning=true)` (mất `< 5 giây`).
  - `prod`: `dbt-bigquery` (`location: asia-southeast1`, `maximum_bytes_billed: 500000000` chặn cứng 500 MB/query để luôn nằm gọn trong Always Free 1 TB/tháng) đọc Hive External Table trỏ sang GCS `asia-southeast1`.
- **Chiến lược chống khóa file `.duckdb`:**
  - `dbt` chỉ chạy dưới pool `dbt_duckdb = 1 slot`.
  - Sau khi toàn bộ test `error` pass, script `src/load/export_gold.py` mở DuckDB **read-only** trong vài trăm mili-giây để xuất Parquet ra `gold_export/_tmp/*.parquet` → `os.replace()` (atomic) và upsert Postgres Serving.
  - Streamlit **chỉ đọc `gold_export` hoặc Postgres/BigQuery**, tuyệt đối không mount hay mở file `.duckdb`.
- **Kiểm thử Idempotency trong CI (`scripts/check_idempotency.py`):**
  1. Chạy `ingest + dbt build --target ci` lần 1 trên offline fixtures → lưu `row_count` và `md5` toàn bảng các model Silver/Gold.
  2. Chạy lặp lại lần 2 trên cùng bộ fixtures (mô phỏng retry/lookback trùng lặp) → assert `row_count` và `md5` **khớp 100%**.
