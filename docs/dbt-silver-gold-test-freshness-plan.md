# Kế hoạch triển khai dbt: Silver, Gold, Tests & Freshness

> Ngày lập: 2026-12-09 | Trạng thái: **Kế hoạch triển khai** (chưa viết SQL Silver/Gold/Freshness vào `dbt/` chính)
> Phụ thuộc thực tế: `dbt-core==1.12.6`, `dbt-duckdb==1.11.0`, `duckdb==2.0.0` (xem [requirements.txt](../requirements.txt))
> Tài liệu liên quan: [dbt_medallion_design.md](dbt_medallion_design.md) · [silver-implementation-guide.md](silver-implementation-guide.md) · [dbt-development-guide.md](dbt-development-guide.md) · [bronze-implementation-guide.md](bronze-implementation-guide.md) · [requirements.md](requirements.md)

---

## 1. Hiện trạng & Khoảng trống cần triển khai

| Hạng mục | Tài liệu thiết kế / mẫu | Code hiện có trong `dbt/` | Khoảng trống cần làm |
|---|---|---|---|
| **Bronze** | Đã hoàn tất ([bronze-implementation-guide.md](bronze-implementation-guide.md)) | 4 view `brz_*` + `schema.yml` + 3 singular tests + `test_dbt_bronze.py` (39 dbt tests xanh) | Giữ ổn định; chỉ bổ sung `sources.yml` nếu dùng `dbt source freshness` trực tiếp trên Parquet |
| **Silver** | Đã có mẫu SQL/YAML & checklist chi tiết ([silver-implementation-guide.md](silver-implementation-guide.md)) | 5 file trong `dbt/models/silver/` còn **0 byte** (`stg_*.sql`, `schema.yml`) | Viết code thật vào `dbt/models/silver/`, thêm `generic/test_unique_grain.sql`, 3 singular tests và `tests/integration/test_dbt_silver.py` |
| **Seeds & Snapshots** | Có thiết kế SCD2 trong [dbt_medallion_design.md](dbt_medallion_design.md) | Có `dbt/seeds/dim_asset_universe.csv` (50 mã); `dbt/snapshots/` trống | Khai báo `seed-paths`/`snapshot-paths` trong `dbt_project.yml`, viết `snap_dim_asset.sql` và `dim_time_spine` |
| **Gold** | Mới có sơ đồ lineage & ý tưởng bảng trong [dbt_medallion_design.md](dbt_medallion_design.md) | 10 file trong `dbt/models/gold/` còn **0 byte** | Chốt công thức từng chỉ số, grain duy nhất cho từng bảng, `contract: {enforced: true}`, SQL + YAML + integration tests |
| **Tests (5 tầng)** | Mới nêu bảng kim tự tháp trong [dbt_medallion_design.md](dbt_medallion_design.md) | Mới có 3 Bronze singular tests | Xây đủ 5 tầng: Generic tests tự viết (offline) → Schema tests → Singular cross-check (`error`/`warn` + `store_failures`) → Data Contracts → dbt native `unit_tests` + 2-run CI Idempotency |
| **Freshness & Ops** | Mới nêu bảng ngưỡng `90m`/`180m` & `26h`/`48h` | Chưa có `sources.yml`, `dbt/models/ops/` trống | Thiết kế `sources.yml` tương thích `dbt-duckdb`, tách rõ *Pipeline Freshness* vs *Per-Symbol Market Freshness* (bắt Silent Stale Symbol), xử lý `as_of_utc` cho offline CI |

---

## 2. Bốn nguyên tắc kỹ thuật chốt trước khi code

1. **Giữ an toàn cho target `smoke` trong CI Docker:**
   Mọi folder mới khai báo trong [dbt_project.yml](../dbt/dbt_project.yml) (`silver`, `gold`, `ops`, `seeds`, `snapshots`) và mọi singular test mới **phải gắn điều kiện** `+enabled: "{{ target.name != 'smoke' }}"` để job `Docker runtime` (chỉ chạy `platform_probe`) không bao giờ đọc vào lake Parquet.
2. **Zero external dbt packages trong CI offline:**
   CI hiện tại chạy hoàn toàn offline không có `dbt deps` ([ci.yml](../.github/workflows/ci.yml)). Không kéo `dbt_utils` hay `dbt_expectations`; tự viết các generic tests nhỏ, rõ ràng trong `dbt/tests/generic/` (`unique_grain`, `non_negative`, `ratio_bounds`, `accepted_range`).
3. **Trung thực với dữ liệu thật hiện có — không bịa số liệu:**
   - Giá/volume giữ nguyên `DECIMAL(38,18)`; các tỷ lệ dẫn xuất (`DOUBLE`) đi qua [safe_ratio.sql](../dbt/macros/safe_ratio.sql) (mẫu `<= 0` hoặc `NULL` → `NULL`).
   - **Điểm cần lưu ý ở DefiLlama:** bộ ingestion hiện tại lưu 7 metric (`tvl_usd`, `fees_{24h,7d,30d}_usd`, `revenue_{24h,7d,30d}_usd`) và **chưa có cột `market_cap`**. Do đó:
     - Tính ngay `fee_tvl_ann = safe_ratio(fees_30d_usd * 12, tvl_usd)`, `rev_tvl_ann = safe_ratio(revenue_30d_usd * 12, tvl_usd)` và `rev_to_fee_ratio = safe_ratio(revenue_30d_usd, fees_30d_usd)`.
     - Cột `ps_fees_ann` / `ps_rev_ann` (nếu giữ trong contract) để `NULL` kèm ghi chú `market_cap_unavailable` cho đến khi có nguồn `market_cap` được kiểm chứng; tuyệt đối không ước lượng giả.
   - **Điểm cần lưu ý ở OKX vs Binance:** nghiệm thu 05/12 ghi nhận `11/16.948` cặp có lệch giá đóng cửa `> 1%` (METIS: 8, TRX: 2, ZK: 1) và `CAKE`/`RUNE`/`FET` chưa cấu hình OKX; `TAO` có `158/158` ngày sau listing ([phase-1a-acceptance-2026-12-05.md](reports/phase-1a-acceptance-2026-12-05.md)). Vì vậy test đối soát liên sàn phải đặt `severity: warn` + `store_failures: true`, không chặn nhầm WAP gate.
4. **Ranh giới hạ tầng & Serving:**
   Giữ shared Airflow scheduler tắt và **chưa publish ra Postgres Serving** trong các PR chỉ xây dbt Silver/Gold/Tests/Freshness. Mọi lệnh chạy local dùng file `.duckdb` riêng trong `.local/` theo [bronze-implementation-guide.md](bronze-implementation-guide.md).

---

## 3. Kế hoạch chi tiết theo 6 Slice triển khai

### Slice 1 — Silver Layer & Generic Tests (`dev-silver`)

Mục tiêu: đưa toàn bộ mẫu đã kiểm chứng ở [silver-implementation-guide.md](silver-implementation-guide.md) vào `dbt/` chính và phủ integration test offline.

| File cần tạo / cập nhật | Nội dung chính |
|---|---|
| `dbt/dbt_project.yml` | Khai báo thêm `gold`, `ops`, `seeds`, `snapshots` (đều `+enabled: "{{ target.name != 'smoke' }}"`); đặt `+store_failures_schema: audit` cho tests |
| `dbt/tests/generic/test_unique_grain.sql` | Generic test kiểm tra khóa ghép không trùng (`group by ... having count(*) > 1`) |
| `dbt/tests/generic/test_non_negative.sql` | Generic test kiểm tra cột số `>= 0` (bỏ qua `NULL` hợp lệ) |
| `dbt/models/silver/stg_ohlcv_1h.sql` | Incremental `delete+insert`, `unique_key=['symbol','venue','interval','bar_ts']`, `on_schema_change='fail'`, Receipt Guard (`t.symbol is null or s._ingested_at > t._ingested_at`), thêm `bar_date`, `taker_buy_ratio`, `has_orderflow` |
| `dbt/models/silver/stg_ohlcv_1d.sql` | Tương tự trên nguồn `brz_ohlcv_1d` |
| `dbt/models/silver/stg_okx_ohlcv_1d.sql` | Tương tự trên nguồn `brz_okx_ohlcv_1d`, giữ `NULL` cho cột orderflow (`has_orderflow = false`) |
| `dbt/models/silver/stg_protocol_fundamental.sql` | Incremental `delete+insert`, `unique_key=['symbol','snapshot_dt']`, tách 7 cột `*_status` từ `metrics_json`, giữ nguyên `NULL` với `partial`/`not_configured`/`unavailable`/`source_unavailable` |
| `dbt/models/silver/schema.yml` | Mô tả cột, `unique_grain`, `not_null` cho toàn khóa + provenance, `accepted_values` cho `venue` và `interval` |
| `dbt/tests/assert_silver_candle_domain.sql` | Kiểm tra OHLCV invariants (`open > 0`, `low <= least(open,close)`, `high >= greatest(open,close)`, `close_time > bar_ts`, `close_time <= _ingested_at`, `bar_date = dt`, `0 <= taker_buy_ratio <= 1`) |
| `dbt/tests/assert_silver_metric_status.sql` | Allowlist 6 trạng thái provider, `status='ok' <=> metric is not null`, `metric >= 0` |
| `dbt/tests/assert_silver_preserves_bronze.sql` | Đối soát 2 chiều Bronze ↔ Silver không rơi dòng, không đổi giá trị Decimal hay provenance |
| `tests/integration/test_dbt_silver.py` | Test offline 6 kịch bản: (1) first build + rerun idempotency (hash 100% khớp), (2) receipt mới hơn ghi đè correction đúng 1 dòng, (3) receipt cũ không ghi đè mới, (4) backfill mã mới có `bar_ts` cũ hơn global max vẫn nạp đủ, (5) mã rời current universe không bị xóa lịch sử, (6) negative cases (OHLC sai, thiếu cột, status lạ, trùng khóa) đều bị reject |

**Tiêu chí xong Slice 1:**
- `dbt build --select +path:models/silver` chạy 2 lượt liên tiếp trên lake 05/12 cho đúng 8.400 / 18.250 / 16.948 / 50 dòng, 0 lỗi, business hash khớp tuyệt đối.
- `pytest` và `ruff` xanh 100%.

---

### Slice 2 — Seeds, SCD2 Snapshot & Time Spine (`dev-silver` hoặc `dev-gold-foundation`)

Mục tiêu: cung cấp chiều tài sản (có lịch sử thay đổi) và trục thời gian chuẩn UTC cho tầng Gold mà **không làm mất dữ liệu lịch sử** của mã đã từng có trong Silver.

| Thành phần | Vị trí | Chiến lược & Grain |
|---|---|---|
| Seed danh mục | `dbt/seeds/dim_asset_universe.csv` + `dbt/seeds/schema.yml` | Khai báo `column_types` rõ ràng (`varchar`, `boolean`), `unique` trên `symbol`, `accepted_values` cho `sector` (`Layer1`, `DeFi`, `Layer2`, `Infra`, `Pay/Meme`) |
| SCD2 Snapshot | `dbt/snapshots/snap_dim_asset.sql` | `strategy='check'`, `unique_key='symbol'`, `check_cols=['binance_symbol','okx_inst_id','sector','chain_name','tvl_slug','fees_slug','fallback_exchange','is_active']`, `invalidate_hard_deletes=true`. Grain: `(symbol, dbt_valid_from)` |
| Dimension hiện hành / lịch sử | `dbt/models/silver/dim_asset.sql` (view nhẹ từ `snap_dim_asset`) | Phơi ra `symbol`, `sector`, `is_active`, `valid_from`, `valid_to`, `is_current` để Gold join rõ ràng (`is_current = true` cho Screener hôm nay; khoảng `[valid_from, valid_to)` khi đối chiếu lịch sử) |
| Time Spine `1h` | `dbt/models/silver/dim_time_spine_1h.sql` | Sinh lưới giờ UTC liên tục `[min(bar_ts), max(bar_ts)]` bằng `generate_series` (DuckDB) / macro `adapter.dispatch` (BigQuery sau này) để đánh dấu `is_missing` trong `feature_orderflow_1h` |

> [!IMPORTANT]
> **Ghi chú về lịch sử `universe_membership`:** Bảng `state.universe_membership` trong Postgres ([002_universe_history.sql](../sql/state/002_universe_history.sql)) ghi lại hiệu lực quan sát lúc ingest. Ở local DuckDB, `snap_dim_asset` theo dõi thay đổi từ `dim_asset_universe.csv`; khi ghép dữ liệu quá khứ từ trước ngày snapshot đầu tiên, không suy diễn ngược trạng thái active cho toàn bộ 365 ngày backfill.

---

### Slice 3 — Gold Nhánh Hourly (`tag:hourly`)

Mục tiêu: hoàn thiện nhánh chạy mỗi giờ (`< 10s` trên DuckDB) phục vụ Tab 1, Tab 3 và cầu nối `asset_baseline_7d` cho Phase 2 Streaming.

#### 3.1 `dbt/models/gold/fact_price_1h.sql`
- **Materialization:** `incremental` (`delete+insert`), `unique_key=['symbol', 'bar_ts']`, `tags=['gold', 'hourly']`, `contract: {enforced: true}`.
- **Nguồn:** `ref('stg_ohlcv_1h')` left join `dim_asset` (lấy `sector`, không lọc bỏ mã nếu thiếu metadata).
- **Cột chính:** `symbol`, `sector`, `bar_ts`, `close_time`, `bar_date`, `open`, `high`, `low`, `close`, `volume`, `quote_asset_volume`, `number_of_trades` (giữ `DECIMAL(38,18)` cho giá/volume), cộng thêm `prev_close_1h`, `pct_return_1h` (tính bằng `safe_ratio(close - lag(close), lag(close))` theo `partition by symbol order by bar_ts`, chỉ tính khi `bar_ts - lag(bar_ts) = interval '1 hour'` để **không tính sai return nhảy cóc qua gap**!).

#### 3.2 `dbt/models/gold/feature_orderflow_1h.sql`
- **Materialization:** `incremental` (`delete+insert`), `unique_key=['symbol', 'bar_ts']`, `tags=['gold', 'hourly']`, `contract: {enforced: true}`.
- **Nguồn:** `dim_time_spine_1h` × tập `symbol` đã có trong khoảng `[min_bar_ts_of_symbol, max_bar_ts_global]` (tránh sinh dòng `is_missing=true` cho khoảng **trước ngày niêm yết**!) left join `ref('fact_price_1h')` và `ref('stg_ohlcv_1h')`.
- **Cột dẫn xuất:**
  - `is_missing` (`boolean`): `true` nếu giờ đó không có nến đóng.
  - `taker_buy_ratio` (`double`): từ Silver (`NULL` khi `is_missing` hoặc `quote_asset_volume <= 0`).
  - `taker_sell_quote_vol` (`decimal(38,18)`): `quote_asset_volume - taker_buy_quote_vol`.
  - `net_taker_flow_usd` (`decimal(38,18)`): `2 * taker_buy_quote_vol - quote_asset_volume`.
  - `avg_trade_size_usd` (`double`): `safe_ratio(quote_asset_volume, number_of_trades)`.
  - `session_bucket` (`varchar`): macro `utc_session_bucket('bar_ts')`:
    - `00 <= hour_utc < 08` → `'Asia'`
    - `08 <= hour_utc < 16` → `'Europe'`
    - `16 <= hour_utc < 24` → `'US'`
  - `vol_zscore_24h` (`double`): z-score `quote_asset_volume` trên cửa sổ 24 giờ gần nhất (`null` nếu `< 12` nến hợp lệ hoặc `stddev = 0`).

#### 3.3 `dbt/models/gold/asset_baseline_7d.sql`
- **Materialization:** `table`, `tags=['gold', 'hourly']`, `contract: {enforced: true}`.
- **Grain:** `(symbol)` — luôn phản ánh cửa sổ 168 giờ gần nhất tính tới `max(bar_ts)` của toàn dataset (hoặc `var('as_of_utc')`).
- **Cột hợp đồng (cho Phase 2 Anomaly Detector đọc < 1 ms từ Postgres Serving):**
  - `symbol`, `sector`, `as_of_bar_ts`
  - `bars_available_7d` (`integer`, tối đa `168`), `baseline_status` (`'READY'` khi `>= 120` giờ, `'WARMUP'` khi `< 120` giờ)
  - `avg_vol_5m_usd = avg(quote_asset_volume / 12.0)`
  - `std_vol_5m_usd = stddev_samp(quote_asset_volume / 12.0)`
  - `avg_taker_buy_7d = avg(taker_buy_ratio)`
  - `std_taker_buy_7d = stddev_samp(taker_buy_ratio)`
  - `hourly_ret_std_7d = stddev_samp(pct_return_1h)`
  - `avg_trade_size_7d = avg(avg_trade_size_usd)`

---

### Slice 4 — Gold Nhánh Daily & Quantamental Marts (`tag:daily`)

Mục tiêu: xây đủ các fact/feature ngày và 2 mart cuối (`screener_score`, `insight_sector`) trả lời trọn bộ câu hỏi ở Phụ lục B của [requirements.md](requirements.md).

#### 4.1 `dbt/models/gold/fact_price_daily.sql`
- **Materialization:** `incremental` (`delete+insert`), `unique_key=['symbol', 'bar_date']`, `tags=['gold', 'daily']`, `contract: {enforced: true}`.
- **Nguồn:** `ref('stg_ohlcv_1d')` (Binance chính) left join `ref('stg_okx_ohlcv_1d')` trên `(symbol, bar_date)` + `dim_asset`.
- **Cột chính:** OHLCV ngày từ Binance (`DECIMAL(38,18)`), `pct_return_1d` (kiểm tra liên tiếp `bar_date - prev_bar_date = 1`), `okx_close` (`DECIMAL(38,18)`, nullable), `okx_close_diff_pct = safe_ratio(abs(close - okx_close), close)`, `has_okx_reconciliation` (`boolean`).

#### 4.2 `dbt/models/gold/feature_technical_daily.sql`
- **Materialization:** `table` (50 mã × 365 ngày = ~18.250 dòng, build `< 1s`, đảm bảo rolling window 30d/90d luôn nhất quán không lệch biên), `tags=['gold', 'daily']`, `contract: {enforced: true}`.
- **Grain:** `(symbol, bar_date)`.
- **Chỉ số (tính theo `partition by symbol order by bar_date`):**
  - `ret_1d`, `ret_7d`, `ret_30d` (chỉ tính khi đủ số ngày lịch sử, không dùng `coalesce(..., 0)`).
  - `ma_7`, `ma_30`, `dist_from_ma30_pct = safe_ratio(close - ma_30, ma_30)`.
  - `vol_30d_ann = stddev_samp(pct_return_1d) * sqrt(365)` (crypto giao dịch 365 ngày/năm; chỉ tính khi `count >= 20`).
  - `quote_vol_30d_avg = avg(quote_asset_volume)` trên 30 ngày.
  - `drawdown_90d = safe_ratio(close - max_close_90d, max_close_90d)`.
  - `bars_history_count` (nhận diện mã mới niêm yết có lịch sử ngắn).

#### 4.3 `dbt/models/gold/fact_protocol_fundamental.sql`
- **Materialization:** `incremental` (`delete+insert`), `unique_key=['symbol', 'snapshot_dt']`, `tags=['gold', 'daily']`, `contract: {enforced: true}`.
- **Nguồn:** `ref('stg_protocol_fundamental')`.
- **Quy tắc chống look-ahead & chống số 0 giả:**
  - Không nội suy snapshot ngày sau cho ngày trước.
  - Giữ toàn bộ 7 metric gốc + 7 cột `*_status`.
  - Chỉ tính tỷ lệ khi cả tử và mẫu đều có `status = 'ok'` và mẫu `> 0`:
    - `fee_tvl_ann = safe_ratio(fees_30d_usd * 12, tvl_usd)`
    - `rev_tvl_ann = safe_ratio(revenue_30d_usd * 12, tvl_usd)`
    - `rev_to_fee_ratio = safe_ratio(revenue_30d_usd, fees_30d_usd)`
    - `ps_fees_ann`, `ps_rev_ann`: `cast(null as double)` (chờ nguồn `market_cap` chính thức; ghi rõ trong `schema.yml`).
  - `fundamental_coverage_ratio`: số metric đạt `'ok'` / 7 (`0.0` đến `1.0`).
  - `fundamental_tier`: `'FULL'` (tvl + fees_30d đều `'ok'`), `'PARTIAL'` (có ít nhất 1 metric `'ok'`), `'NON_DEFI_OR_UNMAPPED'` (tất cả `'not_configured'`), `'UNAVAILABLE'` (còn lại).

#### 4.4 `dbt/models/gold/fact_sector_correlation.sql`
> [!WARNING]
> **Sửa lỗi thiết kế trộn 2 grain:** Trong `dbt_medallion_design.md`, bảng này từng ghi 2 grain khác nhau (`(sector_a, sector_b, as_of_dt)` và `(symbol, as_of_dt)`). Trộn 2 grain vào 1 bảng sẽ phá vỡ `unique_grain` và làm sai phép `SUM`/`AVG`.

**Phương án sạch (chốt trong plan):**
- `fact_sector_correlation.sql` giữ **1 grain duy nhất**: `(symbol, as_of_dt)` (`tags=['gold', 'daily']`, `contract: {enforced: true}`):
  - `corr_vs_btc_30d = corr(r_asset, r_btc)` trên cửa sổ 30 ngày gần nhất (cần `>= 20` cặp ngày trùng nhau).
  - `beta_vs_btc_30d = safe_ratio(covar_samp(r_asset, r_btc), var_samp(r_btc))` (với `BTC`: `beta = 1.0`, `corr = 1.0`).
  - `ret_30d`, `btc_ret_30d`, **`residual_return_30d = ret_30d - beta_vs_btc_30d * btc_ret_30d`** (BTC-Adjusted Alpha).
  - `pair_days_30d` (số ngày ghép cặp hợp lệ).
- Nếu Tab 1 cần thêm ma trận tương quan 5×5 giữa 5 ngành, tách riêng 1 model nhỏ `fact_sector_corr_matrix.sql` với grain `(sector_a, sector_b, as_of_dt)` (25 dòng/ngày) thay vì gộp chung bảng.

#### 4.5 `dbt/models/gold/screener_score.sql`
- **Materialization:** `table`, `tags=['gold', 'daily']`, `contract: {enforced: true}`.
- **Grain:** `(symbol, as_of_dt)` — snapshot ngày phân tích mới nhất (`max(bar_date)` hoặc `var('as_of_date')`), chỉ gồm các mã hiện đang `is_active = true` theo `dim_asset` (hoặc giữ cờ `is_active` để UI lọc).
- **6 nhân tố xếp hạng `PERCENT_RANK()` trong cùng `sector` (`0.0` → `1.0`, `NULL` giữ nguyên `NULL`):**
  1. `rank_momentum` (`ret_30d` cao hơn tốt hơn) — trọng số `0.20`
  2. `rank_taker_flow` (`avg_taker_buy_7d` cao hơn tốt hơn) — trọng số `0.20`
  3. `rank_liquidity` (`quote_vol_30d_avg` cao hơn tốt hơn) — trọng số `0.15`
  4. `rank_low_vol` (`-vol_30d_ann`, biến động thấp hơn tốt hơn) — trọng số `0.15`
  5. `rank_fees` (`fees_30d_usd` cao hơn tốt hơn — nullable) — trọng số `0.15`
  6. `rank_fee_tvl` (`fee_tvl_ann` cao hơn tốt hơn — nullable) — trọng số `0.15`
- **Điểm tổng hợp & Xử lý NULL minh bạch (FR-ANA-02):**
  - `factors_available` (`0..6`), `data_completeness = factors_available / 6.0`.
  - `composite_score_weighted`: trung bình có trọng số chuẩn hóa theo **tổng trọng số các nhân tố non-null** (chỉ tính khi đủ tối thiểu 4 nhân tố giá/orderflow).
  - `strict_fundamental_score`: chỉ tính khi đủ cả 6 nhân tố (không bịa 0 cho `Infra` / `Pay/Meme`).
  - `ranking_status`:
    - `'RANKED'`: đủ `6/6` nhân tố (hoặc `fees` + `fee_tvl` đều `'ok'` và đủ 4 nhân tố thị trường).
    - `'PARTIAL'`: đủ 4 nhân tố thị trường nhưng thiếu 1–2 nhân tố on-chain (ví dụ `Infra`, `Pay/Meme`, `DOT`, `AAVE` khi `partial`).
    - `'NOT_RANKABLE'`: thiếu quá 1 nhân tố thị trường (ví dụ mã mới niêm yết chưa đủ 20 ngày).
  - `sector_rank`: `dense_rank()` theo `composite_score_weighted desc` trong cùng `sector` (chỉ xếp hạng `RANKED`/`PARTIAL`, `NULL` với `NOT_RANKABLE`).

#### 4.6 `dbt/models/gold/insight_sector.sql`
- **Materialization:** `table`, `tags=['gold', 'daily']`, `contract: {enforced: true}`.
- **Grain:** `(sector, as_of_dt)` (5 dòng cho 5 ngành).
- **Cột tổng hợp phục vụ Tab 1:**
  - `asset_count`, `ranked_count`, `partial_count`, `not_rankable_count`
  - `total_tvl_usd`, `total_fees_30d_usd`, `total_revenue_30d_usd` (chỉ cộng các mã có `status = 'ok'`, kèm `tvl_reporting_assets`, `fees_reporting_assets` để dashboard ghi rõ độ phủ)
  - `sector_fee_tvl_ann = safe_ratio(total_fees_30d_usd * 12, total_tvl_usd)`
  - `avg_ret_7d`, `avg_ret_30d`, `avg_residual_return_30d`, `avg_beta_vs_btc_30d`
  - `avg_taker_buy_7d`, `asia_avg_taker_buy_7d`, `europe_avg_taker_buy_7d`, `us_avg_taker_buy_7d`
  - `asia_quote_vol_share_7d`, `europe_quote_vol_share_7d`, `us_quote_vol_share_7d`

---

### Slice 5 — Chiến lược Testing 5 Tầng (Data Quality Pyramid & WAP Gate)

Toàn bộ test chia rõ 2 mức nghiêm trọng để thực thi **Write–Audit–Publish (WAP)**:
- **`severity: error`** → làm `dbt build` trả exit code != 0, **chặn cứng** bước xuất Serving (Dashboard giữ bản sạch trước đó).
- **`severity: warn` + `store_failures: true`** → ghi dòng vi phạm vào schema `main_audit` (phục vụ Tab 4 *Data Quality & Ops* và cảnh báo P2) nhưng không chặn pipeline.

| Tầng | Vị trí | Danh sách kiểm thử cụ thể | Mức độ |
|---|---|---|---|
| **1. Generic Tests tự viết (Offline)** | `dbt/tests/generic/` | `test_unique_grain.sql`, `test_non_negative.sql`, `test_ratio_bounds.sql` (`0 <= col <= 1`) | `error` |
| **2. Schema Tests** | `models/{bronze,silver,gold}/schema.yml` | `unique_grain`, `not_null` trên toàn khóa + provenance + cột bắt buộc; `accepted_values` cho `venue`, `interval`, `sector`, `session_bucket`, `ranking_status`, `baseline_status`; `relationships` từ Gold `symbol` → `dim_asset` | `error` |
| **3. Singular Domain & Cross-Check Tests** | `dbt/tests/assert_*.sql` | ① `assert_silver_candle_domain.sql` (OHLCV + close_time <= _ingested_at + `bar_date = dt`)<br/>② `assert_silver_metric_status.sql` (6 trạng thái + null consistency)<br/>③ `assert_silver_preserves_bronze.sql` (không rơi/lệch ô số)<br/>④ `assert_no_unclosed_candles.sql` (`close_time <= coalesce(var('as_of_utc'), _ingested_at)`)<br/>⑤ `assert_gold_ranking_no_fake_zero.sql` (nhóm `Pay/Meme` không có `fees_30d_usd = 0` giả, `ranking_status != 'RANKED'` khi thiếu TVL/Fees)<br/>⑥ `assert_1h_reconciles_1d.sql` (`abs(sum(vol 24x1h) - vol_1d) <= 1e-8` trên các ngày đủ 24 nến, `open`/`close`/`high`/`low` khớp)<br/>⑦ `assert_binance_okx_close_diff.sql` (`okx_close_diff_pct > 0.01`) | ①–⑤: `error`<br/>⑥–⑦: `warn` + `store_failures: true` |
| **4. Data Contracts** | `models/gold/schema.yml` | `config: {contract: {enforced: true}}` khai báo đủ `name` + `data_type` cho toàn bộ 9 model Gold (`DECIMAL(38,18)`, `DOUBLE`, `BIGINT`, `VARCHAR`, `BOOLEAN`, `DATE`, `TIMESTAMPTZ`). Đổi tên/sai kiểu cột làm fail ngay lúc build | `error` |
| **5. Unit Tests (dbt native) & CI Idempotency** | `models/*/unit_tests.yml` + `tests/integration/test_dbt_*.py` + `scripts/check_idempotency.py` | **dbt `unit_tests` (chạy trên DuckDB, không cần file Parquet):**<br/>- `safe_ratio`: mẫu `0`, mẫu âm, `NULL`, chia bình thường<br/>- `feature_orderflow_1h`: phân phiên `07:00 UTC → Asia`, `08:00 UTC → Europe`, `16:00 UTC → US`, đánh dấu `is_missing` đúng không tạo dòng trước ngày listing<br/>- `fact_price_1h`: gap 2 giờ → `pct_return_1h IS NULL` (không nhảy cóc)<br/>- `screener_score`: phân loại đúng `RANKED` / `PARTIAL` / `NOT_RANKABLE` cho `DeFi` vs `Pay/Meme` vs mã mới<br/>**Python Integration & CI Idempotency:**<br/>- Chạy `dbt build` **2 lượt liên tiếp** trên bộ fixture offline, so `row_count` và SHA-256 toàn bảng Silver + Gold phải **khớp 100%** | `error` (chặn PR trong CI) |

---

### Slice 6 — Freshness 24/7 & Ops Monitoring (`sources.yml` + `models/ops/`)

#### 6.1 Tại sao cần 2 lớp Freshness (tránh điểm mù *Silent Stale Symbol*)

Trong dữ liệu tài chính/crypto, chỉ chạy `dbt source freshness` ở mức bảng là **chưa đủ**:
1. **Điểm mù 1 — Nhầm Ingestion Time với Event Time:** nếu kiểm `max(_ingested_at)`, khi một sàn trả HTTP 200 kèm nến cũ của mã bị delist/đổi mã (`MATIC`, `MKR`), `_ingested_at` vẫn mới nhưng thị trường thực tế đã đứng hình.
2. **Điểm mù 2 — Global Max che khuất 1 mã chết ngầm:** nếu 49 mã chạy bình thường và chỉ 1 mã đứng hình, `max(close_time)` toàn bảng vẫn mới → `dbt source freshness` vẫn xanh!

Do đó, hệ thống triển khai **2 lớp Freshness bổ trợ nhau**:

#### 6.2 Lớp A — Dataset-Level Freshness (`dbt/models/bronze/sources.yml`)

Trên `dbt-duckdb 1.11.0`, khai báo `sources.yml` dùng `meta.external_location` trỏ theo `var('lake_root')` để lệnh `dbt source freshness` đọc thẳng Parquet (cùng nguồn với Bronze):

| Source (`lake_bronze`) | Table | `loaded_at_field` | `warn_after` | `error_after` | Ý nghĩa |
|---|---|---|---:|---:|---|
| `lake_bronze` | `binance_ohlcv_1h` | `close_time` | `90 minutes` | `180 minutes` | Phát hiện pipeline `1h` hoặc nguồn Binance ngừng tạo nến mới |
| `lake_bronze` | `binance_ohlcv_1d` | `close_time` | `26 hours` | `48 hours` | Phát hiện job daily `1d` bị lỡ mốc `00:00 UTC` |
| `lake_bronze` | `okx_ohlcv_1d` | `close_time` | `26 hours` | `48 hours` | Phát hiện nguồn đối soát OKX bị trễ |
| `lake_bronze` | `defillama_daily` | `_ingested_at` | `26 hours` | `48 hours` | Snapshot DefiLlama không có `close_time` nến, đo theo `_ingested_at` (kèm kiểm `max(snapshot_dt)`) |

> [!TIP]
> **Xử lý Offline CI / Lake tĩnh (rất quan trọng):**
> `dbt source freshness` mặc định so `loaded_at_field` với `current_timestamp` (đồng hồ thật). Nếu chạy trên bộ lake chụp ngày `2026-12-05` vào hôm nay sẽ luôn báo `ERROR` vì đã cũ nhiều ngày!
> - Trong **live/scheduled run** (hoặc smoke freshness khi đã bật lịch): chạy trực tiếp `dbt source freshness --target dev --vars ...`.
> - Trong **offline CI & kiểm thử local**: truyền fixture có timestamp động theo `datetime.now(UTC)` vào `tests/integration/test_dbt_freshness.py` (1 ca xanh trong ngưỡng `30m`, 1 ca `WARN` ở `120m`, 1 ca `ERROR` ở `240m`), và **không** chạy `dbt source freshness` trực tiếp lên lake lịch sử tĩnh.

#### 6.3 Lớp B — Per-Symbol Freshness & Ops Models (`dbt/models/ops/`)

Tạo 2 model nhẹ trong `dbt/models/ops/` (`+schema: ops`, `+tags: [ops]`, `+enabled: "{{ target.name != 'smoke' }}"`) để phục vụ Tab 4 (*Data Quality & Ops*) và kiểm thử deterministic bằng `var('as_of_utc')`:

1. **`dbt/models/ops/ops_symbol_freshness.sql`** (Grain: `(dataset, symbol)`):
   - Tính cho mọi mã `is_active = true` trong `dim_asset`:
     - `last_bar_ts`, `last_close_time`, `last_ingested_at`
     - `reference_utc = coalesce(cast(var('as_of_utc', none) as timestamptz), current_timestamp)`
     - `market_lag_minutes = datediff('minute', last_close_time, reference_utc)`
     - `ingest_lag_minutes = datediff('minute', last_ingested_at, reference_utc)`
     - `freshness_status`: `'OK'`, `'WARN'`, `'STALE_ERROR'`, `'NOT_CONFIGURED'` (cho OKX với `CAKE`/`RUNE`/`FET`).
2. **`dbt/models/ops/ops_quality_summary.sql`** (Grain: `(check_date, dataset)`):
   - Tổng hợp độ phủ mã active, số mã `STALE_ERROR`, tỷ lệ khớp `1h` vs `1d`, số cặp lệch OKX `> 1%`, và tỷ lệ `ok`/`partial`/`not_configured` của DefiLlama.
3. **Singular test `dbt/tests/assert_no_stale_active_symbols.sql`:**
   - Đọc `ref('ops_symbol_freshness')`, trả về các mã đang `is_active = true` có `freshness_status = 'STALE_ERROR'`.
   - Cấu hình `severity: error` khi chạy live với `enforce_freshness=true` (biến var mặc định `false` khi build lake tĩnh, `true` trong DAG `batch_hourly`/`watchdog` và trong test freshness chuyên biệt).

---

## 4. Lộ trình PR & Tiêu chí nghiệm thu (Definition of Done)

Nên chia thành **4 PR nhỏ, độc lập** theo quy trình nhánh trong [github.md](github.md) (tránh gộp toàn bộ vào 1 PR quá lớn):

| Thứ tự PR | Nhánh đề xuất | Phạm vi bàn giao | Kiểm chứng bắt buộc trước khi merge |
|---|---|---|---|
| **PR 1** | `feat/dbt-silver` | `dbt_project.yml`, `generic/test_unique_grain.sql`, 4 model `stg_*` + `schema.yml`, 3 singular tests Silver, `tests/integration/test_dbt_silver.py` | 2-run idempotency trên lake 05/12 (8.400 / 18.250 / 16.948 / 50) + 6 ca integration test (correction, old receipt, backfill cũ hơn max, inactive history, negative cases) + `ruff` + `pytest` + `smoke` target xanh |
| **PR 2** | `feat/dbt-gold-hourly` | `seeds/schema.yml`, `snap_dim_asset`, `dim_asset`, `dim_time_spine_1h`, `fact_price_1h`, `feature_orderflow_1h`, `asset_baseline_7d` + `contract: enforced` + dbt `unit_tests` + `test_dbt_gold_hourly.py` | Chứng minh không có gap-return sai, không sinh `is_missing` trước ngày listing, đủ cột hợp đồng cho Phase 2 Streaming, thời gian `tag:hourly` < 10s |
| **PR 3** | `feat/dbt-gold-daily` | `fact_price_daily`, `feature_technical_daily`, `fact_protocol_fundamental`, `fact_sector_correlation`, `screener_score`, `insight_sector` + `contract: enforced` + `assert_1h_reconciles_1d` + `assert_binance_okx_close_diff` + `unit_tests` + `test_dbt_gold_daily.py` | Chứng minh 0 số `0` giả ở nhóm `Pay/Meme`/`Infra`, `TAO` 158 ngày không bị lỗi rolling, `1h` vs `1d` pass 300 ngày đủ, `Binance` vs `OKX` báo `warn` đúng 11 outlier trên lake 05/12 |
| **PR 4** | `feat/dbt-freshness-ci` | `bronze/sources.yml`, `ops/ops_symbol_freshness.sql`, `ops/ops_quality_summary.sql`, `assert_no_stale_active_symbols.sql`, `tests/integration/test_dbt_freshness.py`, `scripts/check_idempotency.py`, cập nhật `.github/workflows/ci.yml` | Test `dbt source freshness` (OK / WARN / ERROR) trên fixture động, test bắt Silent Stale Symbol, CI tự chạy 2-run checksum idempotency toàn đồ thị Bronze → Silver → Gold |

---

## 5. Checklist kiểm chứng nhanh khi chạy local

```powershell
# 1. Thiết lập môi trường thực hành riêng (không đụng lake gốc)
$lake = (Resolve-Path '.local/phase1a/2026-12-05/lake' -ErrorAction Stop).Path.Replace('\', '/')
$practiceRoot = (New-Item -ItemType Directory -Force '.local/dbt-practice').FullName
$env:DUCKDB_PATH = "$practiceRoot/crypto_quant.duckdb"
$env:DBT_LOG_PATH = "$practiceRoot/logs"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = 'false'
$vars = "{lake_root: '$($lake.Replace("'", "''"))', as_of_utc: '2026-12-05T03:00:00Z'}"

# 2. Build & test theo từng slice
.local/ci-venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target dev `
  --select +path:models/silver --vars $vars --target-path "$practiceRoot/target"

# 3. Chạy dbt unit tests offline
.local/ci-venv/Scripts/dbt.exe test --project-dir dbt --profiles-dir dbt --target dev `
  --select "test_type:unit" --vars $vars --target-path "$practiceRoot/target"

# 4. Kiểm chứng toàn bộ pytest + ruff (Windows dùng cache riêng trong .local)
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q -o cache_dir=.local/pytest-cache --basetemp=.local/pytest-tmp
```
