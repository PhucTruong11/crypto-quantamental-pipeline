# dbt Medallion, Mô hình Dữ liệu & Data Quality: Thiết kế Chi tiết

> Phiên bản: 2.0 | Phạm vi: `dbt-duckdb` (dev/CI) + `dbt-bigquery` (prod) | Liên kết: [VN_stock_pipeline_architecture.md](file:///d:/Dev/Project/Stock_Prediction/docs/VN_stock_pipeline_architecture.md) · [ingestion_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/ingestion_design.md) · [airflow_orchestration_design.md](file:///d:/Dev/Project/Stock_Prediction/docs/airflow_orchestration_design.md)

---

## 1. Tầm nhìn & Vai trò trong dự án (Project Vision)

Nếu **Ingestion** đưa dữ liệu sạch vào Lake và **Airflow** lo lịch chạy, thì **dbt** chính là "bộ não nghiệp vụ" biến các file Parquet thô thành các bảng phân tích Quantamental đáng tin cậy (Orderflow theo phiên, Capital Efficiency `Fee/TVL`, tách Alpha khỏi BTC-Beta, Screener xếp hạng trong ngành và `asset_baseline_7d` cấp cho nhánh Realtime).

**5 nguyên tắc vàng của tầng dbt trong dự án này:**
1. **Một bộ SQL, chạy 2 Engine (`DuckDB` dev/CI ↔ `BigQuery` prod):** Dùng macro + `adapter.dispatch` để chuyển môi trường chỉ bằng cờ `--target prod`, không sửa logic mô hình.
2. **Incremental thông minh kèm Hive Partition Pruning động:** Không bao giờ quét toàn bộ lake mỗi giờ; tự mở rộng cửa sổ `lookback_days` khi máy local tắt điện nhiều ngày.
3. **Không bịa dữ liệu cho giá trị `NULL`:** Nhóm `Infra` / `Pay/Meme` vốn không có TVL/Fees; mọi tỷ số đi qua macro `safe_ratio` và gắn cờ minh bạch `RANKED` / `PARTIAL` / `NOT_RANKABLE`.
4. **Kim tự tháp Data Quality & Write–Audit–Publish (WAP):** Mọi model Gold bật `contract: {enforced: true}`; test mức `error` fail sẽ chặn bước xuất Serving (Dashboard giữ bản sạch cũ).
5. **Triệt tiêu khóa file `.duckdb` (Single-Writer Isolation):** Chỉ Airflow/dbt ghi vào `/data/duckdb/crypto_quant.duckdb`; sau khi test xanh mới xuất nguyên tử ra `gold_export/*.parquet` và upsert Postgres Serving cho Dashboard đọc.

---

## 2. Cấu trúc Project dbt (`dbt/crypto_quant/`)

```text
dbt/crypto_quant/
  dbt_project.yml              # Cấu hình materialization, tags (hourly/daily), store_failures
  packages.yml                 # dbt-labs/dbt_utils
  profiles.yml                 # dev (duckdb file), ci (duckdb :memory:), prod (bigquery)
  seeds/
    dim_asset_universe.csv     # Curated 50 mã: symbol, sector, chain_name, tvl_slug, fees_slug, fallback_exchange
    factor_weights.csv         # Trọng số 6 nhân tố Quantamental (tách khỏi SQL)
  snapshots/
    snap_dim_asset.sql         # SCD Type 2 theo dõi đổi mã (MATIC->POL), đổi trạng thái, đổi ngành
  macros/
    safe_ratio.sql             # Chia an toàn: mẫu NULL hoặc <= 0 -> NULL
    session_bucket.sql         # Phân loại giờ UTC -> Asia (00-08), Europe (08-16), US (16-24)
    read_lake_parquet.sql      # adapter.dispatch: read_parquet() trên DuckDB vs source() trên BigQuery
    generate_schema_name.sql   # Giữ tên schema sạch: bronze, silver, gold, ops
  models/
    bronze/
      sources.yml              # Khai báo freshness 24/7 (90m warn / 180m error cho 1h)
      brz_ohlcv_1h.sql
      brz_ohlcv_1d.sql
      brz_okx_ohlcv_1d.sql
      brz_defillama_daily.sql
    silver/
      schema.yml               # Generic tests + unit tests
      stg_ohlcv_1h.sql         # tag: hourly, incremental delete+insert + dynamic partition pruning
      stg_ohlcv_1d.sql         # tag: daily, incremental delete+insert
      stg_okx_ohlcv_1d.sql     # tag: daily, phục vụ đối soát chéo
      stg_protocol_fundamental.sql  # tag: daily, gộp parentProtocol + join seed mapping
    gold/
      schema.yml               # Data contracts (enforced: true) + tests
      dim_asset.sql            # View/table từ snap_dim_asset (bản hiện hành + lịch sử)
      dim_sector.sql
      dim_time_spine.sql       # Trục thời gian UTC liên tục (1h và 1d) phát hiện khoảng trống
      fact_price_1h.sql        # tag: hourly
      fact_price_daily.sql     # tag: daily
      feature_orderflow_1h.sql # tag: hourly (Taker Buy Ratio, Avg Trade Size, Session Á-Âu-Mỹ)
      asset_baseline_7d.sql    # tag: hourly (cầu nối Lambda cấp nền 7 ngày cho Phase 2 Streaming!)
      feature_technical_daily.sql   # tag: daily (Momentum 7d/30d, Vol 30d, Drawdown, Liquidity)
      fact_protocol_fundamental.sql # tag: daily (TVL, Fees 30d, Rev 30d, Fee/TVL, P/S)
      fact_sector_correlation.sql   # tag: daily (Corr 30d 5 ngành + BTC-Beta + Residual Alpha)
      insight_sector.sql       # tag: daily (Mart cho Tab 1 Dashboard)
      screener_score.sql       # tag: daily (OBT Mart cho Tab 3 Dashboard)
    ops/
      pipeline_health.sql      # Tổng hợp freshness, stale symbols, chất lượng test cho Tab 4
  tests/
    assert_no_unclosed_candles.sql
    assert_no_stale_active_symbols.sql
    assert_1h_reconciles_1d.sql
    assert_binance_okx_close_diff.sql
```

---

## 3. Sơ đồ Lineage & Bảng Grain từng lớp Medallion

```mermaid
flowchart LR
    subgraph BRZ["Bronze (External Parquet Views)"]
        B1["brz_ohlcv_1h"]
        B2["brz_ohlcv_1d"]
        B3["brz_okx_ohlcv_1d"]
        B4["brz_defillama_daily"]
    end

    subgraph SLV["Silver (Cleaned, Deduped, NUMERIC(28,10))"]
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
| **Bronze** | `brz_ohlcv_1h`, `brz_ohlcv_1d`, `brz_defillama_daily` | `view` | `hourly` / `daily` | Dữ liệu thô từ Parquet Hive (`dt`) | Macro `read_lake_parquet` trừu tượng hoá DuckDB vs BigQuery |
| **Silver** | `stg_ohlcv_1h` | `incremental` (`delete+insert`) | `hourly` | `(symbol, bar_ts)` | Lọc `dt >= current_date - var('lookback_days', 2)` + `_ingested_at` window + `QUALIFY row_number()` |
| **Silver** | `stg_ohlcv_1d` | `incremental` (`delete+insert`) | `daily` | `(symbol, bar_ts)` | Lookback 5 ngày, ép `NUMERIC(28, 10)` |
| **Silver** | `stg_protocol_fundamental` | `incremental` (`delete+insert`) | `daily` | `(symbol, dt)` | Cộng dồn đa phiên bản theo `parentProtocol`, tách `tvl_slug` / `fees_slug` / `chain_name` |
| **Snapshot** | `snap_dim_asset` | `snapshot` (`check`) | `daily` | `(symbol, dbt_valid_from)` | Lưu lịch sử đổi mã (`MATIC → POL`), đổi trạng thái `is_active` |
| **Gold** | `feature_orderflow_1h` | `incremental` (`delete+insert`) | `hourly` | `(symbol, bar_ts)` | `taker_buy_ratio`, `avg_trade_size_usd`, `session_bucket` (`Asia`/`Europe`/`US`), `is_missing` từ Time Spine |
| **Gold** | `asset_baseline_7d` | `table` | `hourly` | `(symbol)` | Tính `avg_vol_5m_equiv`, `std_vol_5m_equiv`, `avg_taker_buy_7d`, `vol_7d_std` đẩy sang Postgres cho Phase 2 Streaming |
| **Gold** | `fact_protocol_fundamental` | `incremental` (`delete+insert`) | `daily` | `(symbol, dt)` | `fee_tvl_ann`, `ps_fees_ann`, `ps_rev_ann` qua `safe_ratio`, gắn cờ `metric_status` |
| **Gold** | `fact_sector_correlation` | `table` | `daily` | `(sector_a, sector_b, as_of_dt)` + `(symbol, as_of_dt)` | Ma trận tương quan 30d giữa 5 ngành + `beta_vs_btc_30d` + **`residual_return = r_asset - beta * r_btc`** |
| **Gold** | `screener_score` | `table` (`contract: enforced`) | `daily` | `(symbol, as_of_dt)` | Xếp hạng Percentile trong cùng ngành theo 6 nhân tố + `data_completeness` + `RANKED`/`PARTIAL`/`NOT_RANKABLE` |
| **Gold** | `insight_sector` | `table` (`contract: enforced`) | `daily` | `(sector, as_of_dt)` | Tổng hợp TVL, Fees/Rev 30d, Taker Flow, hiệu ứng phiên Á–Âu–Mỹ, Residual Alpha theo ngành |

---

## 4. Chi tiết Kỹ thuật SQL Cốt lõi

### 4.1 Incremental với Hive Partition Pruning động (`stg_ohlcv_1h.sql`)

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    tags=['hourly']
) }}

with src as (
  select *
  from {{ ref('brz_ohlcv_1h') }}
  where close_time < _ingested_at
  {% if is_incremental() %}
    and dt >= current_date - interval '{{ var("lookback_days", 2) }} day'
    and _ingested_at >= (
      select coalesce(max(_ingested_at), timestamp '1970-01-01') from {{ this }}
    ) - interval 3 hour
  {% endif %}
)
select
  symbol,
  bar_ts,
  close_time,
  cast(open as numeric(28, 10))                 as open,
  cast(high as numeric(28, 10))                 as high,
  cast(low as numeric(28, 10))                  as low,
  cast(close as numeric(28, 10))                as close,
  cast(volume as numeric(28, 10))               as volume,
  cast(quote_asset_volume as numeric(28, 10))   as quote_asset_volume,
  cast(number_of_trades as bigint)              as number_of_trades,
  cast(taker_buy_quote_vol as numeric(28, 10))  as taker_buy_quote_vol,
  _source,
  _ingested_at,
  dt
from src
qualify row_number() over (
  partition by symbol, bar_ts order by _ingested_at desc
) = 1
```

**Vì sao phải lọc ĐỒNG THỜI cả `dt` lẫn `_ingested_at`?**
- Chỉ lọc `_ingested_at` (không lọc `dt`) → DuckDB/BigQuery buộc phải mở **toàn bộ các thư mục `dt=...`** của cả 6 tháng để đọc cột `_ingested_at` (mất tác dụng partition pruning, tốn query cost trên BigQuery).
- Chỉ lọc `dt >= current_date - 2` (cố định) → nếu laptop tắt điện 5 ngày, các nến kéo bù của ngày thứ 3–5 rơi vào `dt` cũ sẽ bị bỏ sót.
- **Giải pháp kết hợp:** Airflow tính động `lookback_days = max(2, days_since_min_watermark + 1)` và truyền qua `--vars`, giúp bình thường chỉ quét 2 ngày, còn khi phục hồi sau mất điện dài ngày vẫn tự động quét đúng đủ vùng ngày cần bù!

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
  - Streamlit / Looker Studio **chỉ đọc `gold_export` hoặc Postgres/BigQuery**, tuyệt đối không mount hay mở file `.duckdb`.
- **Kiểm thử Idempotency trong CI (`scripts/check_idempotency.py`):**
  1. Chạy `ingest + dbt build --target ci` lần 1 trên offline fixtures → lưu `row_count` và `md5` toàn bảng các model Silver/Gold.
  2. Chạy lặp lại lần 2 trên cùng bộ fixtures (mô phỏng retry/lookback trùng lặp) → assert `row_count` và `md5` **khớp 100%**.
