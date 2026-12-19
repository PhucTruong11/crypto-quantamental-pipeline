# Phụ lục dbt · Thiết kế Gold, freshness và kiểm thử

[Tổng quan Medallion](../dbt_medallion_design.md) · [Hướng dẫn SQL và YAML](README.md) · [Mã Silver hiện có](../../dbt/models/silver/)

**Chỉ dùng để thiết kế.** Bản thảo ngày 19/12/2026 giữ số mục của kế hoạch gốc để đối chiếu với sơ đồ 09. Phần A, B và năm test Silver đã có [mã thực thi](../../dbt/tests/). Khi cần sửa, đọc file thật thay vì sao chép lại mẫu. Phần C–F dưới đây còn cần triển khai, kiểm tra tên cột và chạy fixture trước khi sử dụng. Các chỉ tiêu là điều kiện nghiệm thu đề xuất.

| Muốn thiết kế | Đọc phần |
|---|---|
| Giá giờ, dòng lệnh, baseline cho radar | [C · Hourly](#6-phần-c--gold-nhánh-hourly-taghourly) |
| Giá ngày, kỹ thuật, DeFi, ngành, xếp hạng | [D · Daily](#7-phần-d--gold-nhánh-daily-quantamental-marts--contracts-tagdaily) |
| Phân biệt độ trễ theo bảng và theo mã | [E · Freshness](#8-phần-e--freshness-2-lớp--ops-models) |
| Test đối soát và chạy hai lần | [F · Kiểm chứng](#9-phần-f--singular-tests-dbt-unit-tests-ci-idempotency--integration-tests) |

## 2. Nguyên tắc kỹ thuật khi viết Gold

1. **Cô lập target `smoke` và selection `tag:bronze`:**
   - Mọi folder (`silver`, `gold`, `ops`, `seeds`, `snapshots`), `bronze/sources.yml` và singular tests mới đều gắn `enabled: "{{ target.name != 'smoke' }}"`.
   - `bronze/sources.yml` phải có fallback `var('lake_root', '/data/lake')` để `dbt build --target smoke` không lỗi thiếu biến.
   - Bật `flags: {indirect_selection: cautious}` trong `dbt_project.yml` để test nhiều cha (`assert_silver_preserves_bronze`) không chạy sớm khi CI chỉ gọi `dbt build --select tag:bronze`.
2. **Zero external dbt packages trong CI offline:** không cài `dbt_utils` (không cần mạng); tự viết 3 generic tests trong `dbt/tests/generic/`.
3. **Trung thực với dữ liệu thật (lake 2026-12-12, 53.177 dòng):**
   - `17.200` Binance `1h` (344h/mã), `18.600` Binance `1d` (372 ngày), `17.277` OKX `1Dutc` (`47` mã; `12` cặp lệch `> 1%`; `CAKE`/`RUNE`/`FET` chưa cấu hình), `100` DefiLlama snapshot (`05/12` & `12/12`), `650` ngày-mã đủ 24 giờ khớp `1d` trong `1e-8`.
   - Giữ `DECIMAL(38,18)` cho giá/volume/TVL/fees/revenue; chưa có `market_cap` nên `ps_fees_ann`/`ps_rev_ann` để `NULL`.
4. **Tính tất định bit-exact & ổn định số thực:**
   - Thêm `ORDER BY` xác định bên trong hàm tổng hợp `DOUBLE` của DuckDB (`avg(... order by symbol)`, `corr(... order by bar_date)`, `stddev_samp(... order by bar_ts)`) để tránh lệch `1e-16` giữa 2 lượt chạy song song.
   - Dùng trọng số nguyên `20/20/15/15/15/15` + kẹp `least(1.0, greatest(0.0, ...))` trong `screener_score` để tránh IEEE-754 ra `1.0000000000000002` làm fail `ratio_bounds`.
   - Khi nối DefiLlama vào `screener_score`, `snapshot_dt <= as_of_dt` chỉ kiểm ngày. Cần kiểm thêm receipt và khả năng truy lại đúng phiên bản trước khi dùng cho backtest trong ngày.
5. **Ranh giới hạ tầng:** giữ shared Airflow scheduler tắt và chưa publish Postgres `serving` trong các PR dbt.

---

## 3. Lộ trình ban đầu và tiêu chí nghiệm thu

Phạm vi PR bên dưới là phân chia lúc lập kế hoạch. Hiện seed, snapshot, hai dimension và cả năm singular test Silver đã có trong repo. Kiểm lại [thư mục integration](../../tests/integration/) khi lập PR mới.

| PR | Nhánh | Phạm vi | Tiêu chí kiểm chứng bắt buộc |
|---|---|---|---|
| **PR 1** | `dev-silver` | `dbt_project.yml`, 2 macros, 3 generic tests, 4 model `stg_*` + `schema.yml`, 4 singular tests Silver, `test_dbt_silver.py` | 2 lượt trên lake 12/12 (`17.200/18.600/17.277/100`), 6 ca integration test Silver, `test_dbt_bronze.py` + `smoke` + `ruff` xanh |
| **PR 2** | `dev-gold-hourly` | `seeds/schema.yml`, `snap_dim_asset`, `dim_asset`, `dim_time_spine_1h`, `fact_price_1h`, `feature_orderflow_1h`, `asset_baseline_7d`, `gold/schema.yml` & `unit_tests.yml` (nhánh hourly) | Gap return = `NULL`, không tạo `is_missing` trước ngày niêm yết, correction làm mới `t+1h`, `tag:hourly` `< 10s` |
| **PR 3** | `dev-gold-daily` | `fact_price_daily`, `feature_technical_daily`, `fact_protocol_fundamental`, `fact_sector_correlation`, `fact_sector_corr_matrix`, `screener_score`, `insight_sector`, 3 singular tests Gold, `unit_tests.yml` (nhánh daily) | 0 số `0` giả, chống look-ahead `snapshot_dt <= as_of_dt`, trọng số nguyên không vượt `1.0`, `1h vs 1d` 0 lỗi trên 650 ngày, OKX `warn` đúng 12 outlier |
| **PR 4** | `dev-freshness-ci` | `bronze/sources.yml`, `ops_symbol_freshness`, `ops_quality_summary`, `ops/schema.yml`, `assert_no_stale_active_symbols`, `scripts/check_idempotency.py`, `test_dbt_gold_and_freshness.py`, cập nhật `.github/workflows/ci.yml` | `dbt source freshness` pass/stale trên fixture động, bắt Silent Stale Symbol, 17/17 bảng khớp SHA-256 100% qua 2 lượt |

---

## 6. Phần C — Gold Nhánh Hourly (`tag:hourly`)

### 6.1 `dbt/models/gold/fact_price_1h.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    on_schema_change='fail',
    tags=['gold', 'hourly']
) }}

with
{% if is_incremental() %}
changed_keys as (
    select s.symbol, s.bar_ts
    from {{ ref('stg_ohlcv_1h') }} s
    left join {{ this }} t
        on s.symbol = t.symbol and s.bar_ts = t.bar_ts
    where t.symbol is null or s._ingested_at > t._ingested_at
),
target_keys as (
    -- Mở rộng +1h để nếu sửa giá nến quá khứ thì pct_return_1h của giờ kế tiếp tự tính lại.
    select symbol, bar_ts from changed_keys
    union
    select symbol, bar_ts + interval '1 hour' as bar_ts from changed_keys
),
window_scope as (
    select symbol, bar_ts from target_keys
    union
    select symbol, bar_ts - interval '1 hour' as bar_ts from target_keys
),
src as (
    select s.*
    from {{ ref('stg_ohlcv_1h') }} s
    inner join window_scope w
        on s.symbol = w.symbol and s.bar_ts = w.bar_ts
),
{% else %}
src as (
    select * from {{ ref('stg_ohlcv_1h') }}
),
{% endif %}
assets as (
    select symbol, sector from {{ ref('dim_asset') }} where is_current = true
),
ordered as (
    select
        s.symbol,
        coalesce(a.sector, 'Unknown') as sector,
        s.bar_ts, s.close_time, s.bar_date,
        s.open, s.high, s.low, s.close, s.volume, s.quote_asset_volume, s.number_of_trades,
        lag(s.bar_ts) over (partition by s.symbol order by s.bar_ts) as prev_bar_ts,
        lag(s.close) over (partition by s.symbol order by s.bar_ts) as raw_prev_close_1h,
        s._ingested_at
    from src s
    left join assets a on s.symbol = a.symbol
)
select
    cast(o.symbol as varchar) as symbol,
    cast(o.sector as varchar) as sector,
    cast(o.bar_ts as timestamptz) as bar_ts,
    cast(o.close_time as timestamptz) as close_time,
    cast(o.bar_date as date) as bar_date,
    cast(o.open as decimal(38,18)) as open,
    cast(o.high as decimal(38,18)) as high,
    cast(o.low as decimal(38,18)) as low,
    cast(o.close as decimal(38,18)) as close,
    cast(o.volume as decimal(38,18)) as volume,
    cast(o.quote_asset_volume as decimal(38,18)) as quote_asset_volume,
    cast(o.number_of_trades as bigint) as number_of_trades,
    cast(
        case
            when o.prev_bar_ts is not null and o.bar_ts = o.prev_bar_ts + interval '1 hour'
                then o.raw_prev_close_1h
            else null
        end as decimal(38,18)
    ) as prev_close_1h,
    cast(
        case
            when o.prev_bar_ts is not null and o.bar_ts = o.prev_bar_ts + interval '1 hour'
                then {{ safe_ratio('o.close - o.raw_prev_close_1h', 'o.raw_prev_close_1h') }}
            else null
        end as double
    ) as pct_return_1h,
    cast(o._ingested_at as timestamptz) as _ingested_at
from ordered o
{% if is_incremental() %}
inner join target_keys tk
    on o.symbol = tk.symbol and o.bar_ts = tk.bar_ts
{% endif %}
```

### 6.2 `dbt/models/gold/feature_orderflow_1h.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    on_schema_change='fail',
    tags=['gold', 'hourly']
) }}

with symbol_bounds as (
    select symbol, min(bar_ts) as first_bar_ts
    from {{ ref('stg_ohlcv_1h') }}
    group by symbol
),
assets as (
    select symbol, sector from {{ ref('dim_asset') }} where is_current = true
),
spine as (
    select
        sb.symbol,
        coalesce(a.sector, 'Unknown') as sector,
        ts.bar_ts, ts.bar_date, ts.session_bucket
    from symbol_bounds sb
    inner join {{ ref('dim_time_spine_1h') }} ts on ts.bar_ts >= sb.first_bar_ts
    left join assets a on sb.symbol = a.symbol
),
joined as (
    select
        sp.symbol, sp.sector, sp.bar_ts, sp.bar_date, sp.session_bucket,
        (f.bar_ts is null) as is_missing,
        f.close, f.volume, f.quote_asset_volume, f.number_of_trades, f.pct_return_1h,
        s.taker_buy_base_vol, s.taker_buy_quote_vol, s.taker_buy_ratio, s._ingested_at
    from spine sp
    left join {{ ref('fact_price_1h') }} f on sp.symbol = f.symbol and sp.bar_ts = f.bar_ts
    left join {{ ref('stg_ohlcv_1h') }} s on sp.symbol = s.symbol and sp.bar_ts = s.bar_ts
),
{% if is_incremental() %}
changed_cutoff as (
    select coalesce(min(j.bar_ts), timestamp '9999-12-31 00:00:00+00') as min_changed_ts
    from joined j
    left join {{ this }} t on j.symbol = t.symbol and j.bar_ts = t.bar_ts
    where t.symbol is null
       or j._ingested_at is distinct from t._ingested_at
       or j.is_missing is distinct from t.is_missing
),
scoped as (
    select j.*
    from joined j
    cross join changed_cutoff c
    where j.bar_ts >= c.min_changed_ts - interval '24 hours'
),
{% else %}
scoped as (select * from joined),
{% endif %}
rolling as (
    select
        symbol, sector, bar_ts, bar_date, session_bucket, is_missing,
        quote_asset_volume, number_of_trades, pct_return_1h, taker_buy_ratio,
        case
            when is_missing or quote_asset_volume is null or taker_buy_quote_vol is null then null
            else quote_asset_volume - taker_buy_quote_vol
        end as taker_sell_quote_vol,
        case
            when is_missing or quote_asset_volume is null or taker_buy_quote_vol is null then null
            else (2 * taker_buy_quote_vol) - quote_asset_volume
        end as net_taker_flow_usd,
        {{ safe_ratio('quote_asset_volume', 'number_of_trades') }} as avg_trade_size_usd,
        avg(cast(quote_asset_volume as double)) over (
            partition by symbol order by bar_ts rows between 23 preceding and current row
        ) as vol_mean_24h,
        stddev_samp(cast(quote_asset_volume as double)) over (
            partition by symbol order by bar_ts rows between 23 preceding and current row
        ) as vol_std_24h,
        count(quote_asset_volume) over (
            partition by symbol order by bar_ts rows between 23 preceding and current row
        ) as vol_count_24h,
        _ingested_at
    from scoped
)
select
    cast(r.symbol as varchar) as symbol,
    cast(r.sector as varchar) as sector,
    cast(r.bar_ts as timestamptz) as bar_ts,
    cast(r.bar_date as date) as bar_date,
    cast(r.session_bucket as varchar) as session_bucket,
    cast(r.is_missing as boolean) as is_missing,
    cast(r.quote_asset_volume as decimal(38,18)) as quote_asset_volume,
    cast(r.number_of_trades as bigint) as number_of_trades,
    cast(r.pct_return_1h as double) as pct_return_1h,
    cast(r.taker_buy_ratio as double) as taker_buy_ratio,
    cast(r.taker_sell_quote_vol as decimal(38,18)) as taker_sell_quote_vol,
    cast(r.net_taker_flow_usd as decimal(38,18)) as net_taker_flow_usd,
    cast(r.avg_trade_size_usd as double) as avg_trade_size_usd,
    cast(
        case
            when r.is_missing or r.vol_count_24h < 12 or r.vol_std_24h is null or r.vol_std_24h <= 0 then null
            else (cast(r.quote_asset_volume as double) - r.vol_mean_24h) / r.vol_std_24h
        end as double
    ) as vol_zscore_24h,
    cast(r._ingested_at as timestamptz) as _ingested_at
from rolling r
{% if is_incremental() %}
cross join changed_cutoff c
where r.bar_ts >= c.min_changed_ts
{% endif %}
```

### 6.3 `dbt/models/gold/asset_baseline_7d.sql`

```sql
{{ config(materialized='table', tags=['gold', 'hourly']) }}

with scoped_flow as (
    select *
    from {{ ref('feature_orderflow_1h') }}
    where bar_ts <= {{ reference_utc() }}
),
latest_anchor as (
    select max(bar_ts) as as_of_bar_ts
    from scoped_flow
    where not is_missing
),
window_7d as (
    select
        f.symbol, f.sector, a.as_of_bar_ts, f.bar_ts, f.is_missing,
        f.quote_asset_volume, f.taker_buy_ratio, f.pct_return_1h, f.avg_trade_size_usd
    from scoped_flow f
    cross join latest_anchor a
    where a.as_of_bar_ts is not null
      and f.bar_ts > a.as_of_bar_ts - interval '168 hours'
      and f.bar_ts <= a.as_of_bar_ts
)
select
    cast(symbol as varchar) as symbol,
    cast(max(sector) as varchar) as sector,
    cast(max(as_of_bar_ts) as timestamptz) as as_of_bar_ts,
    cast(count(*) filter (where not is_missing) as integer) as bars_available_7d,
    cast(
        case when count(*) filter (where not is_missing) >= 120 then 'READY' else 'WARMUP' end
        as varchar
    ) as baseline_status,
    cast(avg(cast(quote_asset_volume as double) / 12.0 order by bar_ts) filter (where not is_missing) as double) as avg_vol_5m_usd,
    cast(stddev_samp(cast(quote_asset_volume as double) / 12.0 order by bar_ts) filter (where not is_missing) as double) as std_vol_5m_usd,
    cast(avg(taker_buy_ratio order by bar_ts) filter (where not is_missing) as double) as avg_taker_buy_7d,
    cast(stddev_samp(taker_buy_ratio order by bar_ts) filter (where not is_missing) as double) as std_taker_buy_7d,
    cast(stddev_samp(pct_return_1h order by bar_ts) filter (where not is_missing) as double) as hourly_ret_std_7d,
    cast(avg(avg_trade_size_usd order by bar_ts) filter (where not is_missing) as double) as avg_trade_size_7d
from window_7d
group by symbol
```

---

## 7. Phần D — Gold Nhánh Daily, Quantamental Marts & Contracts (`tag:daily`)

### 7.1 `dbt/models/gold/fact_price_daily.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_date'],
    on_schema_change='fail',
    tags=['gold', 'daily']
) }}

with
{% if is_incremental() %}
changed_keys as (
    select s.symbol, s.bar_date
    from {{ ref('stg_ohlcv_1d') }} s
    left join {{ this }} t on s.symbol = t.symbol and s.bar_date = t.bar_date
    where t.symbol is null or s._ingested_at > t._ingested_at
    union
    select o.symbol, o.bar_date
    from {{ ref('stg_okx_ohlcv_1d') }} o
    left join {{ this }} t on o.symbol = t.symbol and o.bar_date = t.bar_date
    where t.symbol is null or o._ingested_at > t._ingested_at
),
target_keys as (
    select symbol, bar_date from changed_keys
    union
    select symbol, bar_date + interval '1 day' as bar_date from changed_keys
),
window_scope as (
    select symbol, bar_date from target_keys
    union
    select symbol, bar_date - interval '1 day' as bar_date from target_keys
),
bn as (
    select s.* from {{ ref('stg_ohlcv_1d') }} s
    inner join window_scope w on s.symbol = w.symbol and s.bar_date = w.bar_date
),
okx as (
    select o.* from {{ ref('stg_okx_ohlcv_1d') }} o
    inner join window_scope w on o.symbol = w.symbol and o.bar_date = w.bar_date
),
{% else %}
bn as (select * from {{ ref('stg_ohlcv_1d') }}),
okx as (select * from {{ ref('stg_okx_ohlcv_1d') }}),
{% endif %}
assets as (
    select symbol, sector from {{ ref('dim_asset') }} where is_current = true
),
ordered as (
    select
        b.symbol,
        coalesce(a.sector, 'Unknown') as sector,
        b.bar_date, b.bar_ts, b.close_time,
        b.open, b.high, b.low, b.close, b.volume, b.quote_asset_volume,
        b.number_of_trades, b.taker_buy_ratio,
        lag(b.bar_date) over (partition by b.symbol order by b.bar_date) as prev_bar_date,
        lag(b.close) over (partition by b.symbol order by b.bar_date) as raw_prev_close,
        o.close as okx_close,
        greatest(b._ingested_at, coalesce(o._ingested_at, b._ingested_at)) as _ingested_at
    from bn b
    left join okx o on b.symbol = o.symbol and b.bar_date = o.bar_date
    left join assets a on b.symbol = a.symbol
)
select
    cast(o.symbol as varchar) as symbol,
    cast(o.sector as varchar) as sector,
    cast(o.bar_date as date) as bar_date,
    cast(o.bar_ts as timestamptz) as bar_ts,
    cast(o.close_time as timestamptz) as close_time,
    cast(o.open as decimal(38,18)) as open,
    cast(o.high as decimal(38,18)) as high,
    cast(o.low as decimal(38,18)) as low,
    cast(o.close as decimal(38,18)) as close,
    cast(o.volume as decimal(38,18)) as volume,
    cast(o.quote_asset_volume as decimal(38,18)) as quote_asset_volume,
    cast(o.number_of_trades as bigint) as number_of_trades,
    cast(o.taker_buy_ratio as double) as taker_buy_ratio,
    cast(
        case
            when o.prev_bar_date is not null and o.bar_date = o.prev_bar_date + interval '1 day'
                then {{ safe_ratio('o.close - o.raw_prev_close', 'o.raw_prev_close') }}
            else null
        end as double
    ) as pct_return_1d,
    cast(o.okx_close as decimal(38,18)) as okx_close,
    cast(
        case when o.okx_close is not null then {{ safe_ratio('abs(o.close - o.okx_close)', 'o.close') }} else null end
        as double
    ) as okx_close_diff_pct,
    cast(o.okx_close is not null as boolean) as has_okx_reconciliation,
    cast(o._ingested_at as timestamptz) as _ingested_at
from ordered o
{% if is_incremental() %}
inner join target_keys tk on o.symbol = tk.symbol and o.bar_date = tk.bar_date
{% endif %}
```

### 7.2 `dbt/models/gold/feature_technical_daily.sql`

```sql
{{ config(materialized='table', tags=['gold', 'daily']) }}

with base as (
    select
        symbol, sector, bar_date, close, quote_asset_volume, pct_return_1d,
        lag(bar_date, 7) over (partition by symbol order by bar_date) as bar_date_lag_7,
        lag(close, 7) over (partition by symbol order by bar_date) as close_lag_7,
        lag(bar_date, 30) over (partition by symbol order by bar_date) as bar_date_lag_30,
        lag(close, 30) over (partition by symbol order by bar_date) as close_lag_30,
        avg(cast(close as double)) over (partition by symbol order by bar_date rows between 6 preceding and current row) as raw_ma_7,
        count(close) over (partition by symbol order by bar_date rows between 6 preceding and current row) as cnt_7,
        avg(cast(close as double)) over (partition by symbol order by bar_date rows between 29 preceding and current row) as raw_ma_30,
        count(close) over (partition by symbol order by bar_date rows between 29 preceding and current row) as cnt_30,
        stddev_samp(pct_return_1d) over (partition by symbol order by bar_date rows between 29 preceding and current row) as ret_std_30d,
        count(pct_return_1d) over (partition by symbol order by bar_date rows between 29 preceding and current row) as ret_cnt_30d,
        avg(cast(quote_asset_volume as double)) over (partition by symbol order by bar_date rows between 29 preceding and current row) as raw_quote_vol_30d_avg,
        max(cast(close as double)) over (partition by symbol order by bar_date rows between 89 preceding and current row) as max_close_90d,
        row_number() over (partition by symbol order by bar_date) as bars_history_count
    from {{ ref('fact_price_daily') }}
)
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(bar_date as date) as bar_date,
    cast(close as decimal(38,18)) as close,
    cast(pct_return_1d as double) as ret_1d,
    cast(
        case when bar_date_lag_7 is not null and bar_date = bar_date_lag_7 + interval '7 days'
            then {{ safe_ratio('close - close_lag_7', 'close_lag_7') }} else null end
        as double
    ) as ret_7d,
    cast(
        case when bar_date_lag_30 is not null and bar_date = bar_date_lag_30 + interval '30 days'
            then {{ safe_ratio('close - close_lag_30', 'close_lag_30') }} else null end
        as double
    ) as ret_30d,
    cast(case when cnt_7 >= 7 then raw_ma_7 else null end as double) as ma_7,
    cast(case when cnt_30 >= 30 then raw_ma_30 else null end as double) as ma_30,
    cast(case when cnt_30 >= 30 then {{ safe_ratio('cast(close as double) - raw_ma_30', 'raw_ma_30') }} else null end as double) as dist_from_ma30_pct,
    cast(case when ret_cnt_30d >= 20 and ret_std_30d is not null then ret_std_30d * sqrt(365.0) else null end as double) as vol_30d_ann,
    cast(case when cnt_30 >= 20 then raw_quote_vol_30d_avg else null end as double) as quote_vol_30d_avg,
    cast({{ safe_ratio('cast(close as double) - max_close_90d', 'max_close_90d') }} as double) as drawdown_90d,
    cast(bars_history_count as integer) as bars_history_count
from base
```

### 7.3 `dbt/models/gold/fact_protocol_fundamental.sql`

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'snapshot_dt'],
    on_schema_change='fail',
    tags=['gold', 'daily']
) }}

with src as (
    select s.*
    from {{ ref('stg_protocol_fundamental') }} s
    {% if is_incremental() %}
    left join {{ this }} t on s.symbol = t.symbol and s.snapshot_dt = t.snapshot_dt
    where t.symbol is null or s._ingested_at > t._ingested_at
    {% endif %}
),
scored as (
    select
        s.*,
        (
            (case when s.tvl_status = 'ok' then 1 else 0 end)
            + (case when s.fees_24h_status = 'ok' then 1 else 0 end)
            + (case when s.fees_7d_status = 'ok' then 1 else 0 end)
            + (case when s.fees_30d_status = 'ok' then 1 else 0 end)
            + (case when s.revenue_24h_status = 'ok' then 1 else 0 end)
            + (case when s.revenue_7d_status = 'ok' then 1 else 0 end)
            + (case when s.revenue_30d_status = 'ok' then 1 else 0 end)
        ) as ok_metric_count,
        (
            s.tvl_status = 'not_configured' and s.fees_24h_status = 'not_configured'
            and s.fees_7d_status = 'not_configured' and s.fees_30d_status = 'not_configured'
            and s.revenue_24h_status = 'not_configured' and s.revenue_7d_status = 'not_configured'
            and s.revenue_30d_status = 'not_configured'
        ) as all_not_configured
    from src s
)
select
    cast(symbol as varchar) as symbol,
    cast(snapshot_dt as date) as snapshot_dt,
    cast(sector as varchar) as sector,
    cast(tvl_usd as decimal(38,18)) as tvl_usd,
    cast(tvl_status as varchar) as tvl_status,
    cast(fees_24h_usd as decimal(38,18)) as fees_24h_usd,
    cast(fees_24h_status as varchar) as fees_24h_status,
    cast(fees_7d_usd as decimal(38,18)) as fees_7d_usd,
    cast(fees_7d_status as varchar) as fees_7d_status,
    cast(fees_30d_usd as decimal(38,18)) as fees_30d_usd,
    cast(fees_30d_status as varchar) as fees_30d_status,
    cast(revenue_24h_usd as decimal(38,18)) as revenue_24h_usd,
    cast(revenue_24h_status as varchar) as revenue_24h_status,
    cast(revenue_7d_usd as decimal(38,18)) as revenue_7d_usd,
    cast(revenue_7d_status as varchar) as revenue_7d_status,
    cast(revenue_30d_usd as decimal(38,18)) as revenue_30d_usd,
    cast(revenue_30d_status as varchar) as revenue_30d_status,
    cast(case when fees_30d_status = 'ok' and tvl_status = 'ok' then {{ safe_ratio('fees_30d_usd * 12.0', 'tvl_usd') }} else null end as double) as fee_tvl_ann,
    cast(case when revenue_30d_status = 'ok' and tvl_status = 'ok' then {{ safe_ratio('revenue_30d_usd * 12.0', 'tvl_usd') }} else null end as double) as rev_tvl_ann,
    cast(case when revenue_30d_status = 'ok' and fees_30d_status = 'ok' then {{ safe_ratio('revenue_30d_usd', 'fees_30d_usd') }} else null end as double) as rev_to_fee_ratio,
    cast(null as double) as ps_fees_ann,
    cast(null as double) as ps_rev_ann,
    cast(ok_metric_count / 7.0 as double) as fundamental_coverage_ratio,
    cast(
        case
            when tvl_status = 'ok' and fees_30d_status = 'ok' then 'FULL'
            when ok_metric_count > 0 then 'PARTIAL'
            when all_not_configured then 'NON_DEFI_OR_UNMAPPED'
            else 'UNAVAILABLE'
        end as varchar
    ) as fundamental_tier,
    cast(_ingested_at as timestamptz) as _ingested_at
from scored
```

### 7.4 `dbt/models/gold/fact_sector_correlation.sql`

```sql
{{ config(materialized='table', tags=['gold', 'daily']) }}

with scoped_daily as (
    select * from {{ ref('fact_price_daily') }}
    where bar_date <= {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_daily),
window_30d as (
    select d.symbol, d.sector, a.as_of_dt, d.bar_date, d.pct_return_1d
    from scoped_daily d cross join anchor a
    where a.as_of_dt is not null
      and d.bar_date > a.as_of_dt - interval '30 days'
      and d.bar_date <= a.as_of_dt
),
btc_30d as (
    select bar_date, pct_return_1d as btc_return_1d
    from window_30d where symbol = 'BTC'
),
paired as (
    select
        w.symbol,
        max(w.sector) as sector,
        max(w.as_of_dt) as as_of_dt,
        count(*) filter (where w.pct_return_1d is not null and b.btc_return_1d is not null) as pair_days_30d,
        corr(w.pct_return_1d, b.btc_return_1d order by w.bar_date) as raw_corr_vs_btc_30d,
        covar_samp(w.pct_return_1d, b.btc_return_1d order by w.bar_date) as cov_asset_btc,
        var_samp(b.btc_return_1d order by w.bar_date) as var_btc
    from window_30d w
    left join btc_30d b on w.bar_date = b.bar_date
    group by w.symbol
),
tech_as_of as (
    select t.symbol, t.ret_30d
    from {{ ref('feature_technical_daily') }} t cross join anchor a
    where t.bar_date = a.as_of_dt
),
btc_ret as (select max(ret_30d) as btc_ret_30d from tech_as_of where symbol = 'BTC'),
calc as (
    select
        p.symbol, p.sector, p.as_of_dt, p.pair_days_30d,
        case when p.symbol = 'BTC' and p.pair_days_30d >= 20 then 1.0 when p.pair_days_30d >= 20 then p.raw_corr_vs_btc_30d else null end as corr_vs_btc_30d,
        case when p.symbol = 'BTC' and p.pair_days_30d >= 20 then 1.0 when p.pair_days_30d >= 20 then {{ safe_ratio('p.cov_asset_btc', 'p.var_btc') }} else null end as beta_vs_btc_30d,
        t.ret_30d, br.btc_ret_30d
    from paired p
    left join tech_as_of t on p.symbol = t.symbol
    cross join btc_ret br
)
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(as_of_dt as date) as as_of_dt,
    cast(pair_days_30d as integer) as pair_days_30d,
    cast(corr_vs_btc_30d as double) as corr_vs_btc_30d,
    cast(beta_vs_btc_30d as double) as beta_vs_btc_30d,
    cast(ret_30d as double) as ret_30d,
    cast(btc_ret_30d as double) as btc_ret_30d,
    cast(
        case when ret_30d is not null and beta_vs_btc_30d is not null and btc_ret_30d is not null
            then ret_30d - (beta_vs_btc_30d * btc_ret_30d) else null end
        as double
    ) as residual_return_30d
from calc
```

### 7.5 `dbt/models/gold/fact_sector_corr_matrix.sql`

```sql
{{ config(materialized='table', tags=['gold', 'daily']) }}

with scoped_daily as (
    select * from {{ ref('fact_price_daily') }}
    where bar_date <= {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_daily),
sector_daily_ret as (
    select
        d.sector, a.as_of_dt, d.bar_date,
        avg(d.pct_return_1d order by d.symbol) as sector_return_1d
    from scoped_daily d cross join anchor a
    where a.as_of_dt is not null
      and d.bar_date > a.as_of_dt - interval '30 days'
      and d.bar_date <= a.as_of_dt
      and d.pct_return_1d is not null
    group by d.sector, a.as_of_dt, d.bar_date
),
pairs as (
    select
        a.sector as sector_a,
        b.sector as sector_b,
        max(a.as_of_dt) as as_of_dt,
        count(*) as pair_days_30d,
        corr(a.sector_return_1d, b.sector_return_1d order by a.bar_date) as raw_corr_30d
    from sector_daily_ret a
    inner join sector_daily_ret b on a.bar_date = b.bar_date
    group by a.sector, b.sector
)
select
    cast(sector_a as varchar) as sector_a,
    cast(sector_b as varchar) as sector_b,
    cast(as_of_dt as date) as as_of_dt,
    cast(pair_days_30d as integer) as pair_days_30d,
    cast(
        case
            when sector_a = sector_b and pair_days_30d >= 20 then 1.0
            when pair_days_30d >= 20 then raw_corr_30d
            else null
        end as double
    ) as sector_corr_30d
from pairs
```

### 7.6 `dbt/models/gold/screener_score.sql`

```sql
{{ config(materialized='table', tags=['gold', 'daily']) }}

with scoped_tech as (
    select * from {{ ref('feature_technical_daily') }}
    where bar_date <= {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_tech),
latest_tech as (
    select
        t.symbol, t.sector, t.bar_date as as_of_dt,
        t.close, t.ret_7d, t.ret_30d, t.vol_30d_ann,
        t.quote_vol_30d_avg, t.drawdown_90d, t.bars_history_count
    from scoped_tech t cross join anchor a
    where t.bar_date = a.as_of_dt
),
latest_fundamental as (
    -- Chống look-ahead: chỉ lấy snapshot_dt <= as_of_dt.
    select
        f.symbol, f.snapshot_dt as fundamental_snapshot_dt,
        f.tvl_usd, f.fees_30d_usd, f.revenue_30d_usd, f.fee_tvl_ann, f.fundamental_tier
    from {{ ref('fact_protocol_fundamental') }} f cross join anchor a
    where f.snapshot_dt <= a.as_of_dt
    qualify row_number() over (partition by f.symbol order by f.snapshot_dt desc) = 1
),
base as (
    select
        t.symbol,
        coalesce(da.sector, t.sector) as sector,
        coalesce(da.is_active, false) as is_active,
        t.as_of_dt, t.close, t.ret_7d, t.ret_30d, t.vol_30d_ann, t.quote_vol_30d_avg,
        b.avg_taker_buy_7d, c.beta_vs_btc_30d, c.residual_return_30d,
        f.fundamental_snapshot_dt,
        case when f.fundamental_snapshot_dt is not null
            then cast(datediff('day', f.fundamental_snapshot_dt, t.as_of_dt) as integer)
            else null end as fundamental_age_days,
        f.tvl_usd, f.fees_30d_usd, f.revenue_30d_usd, f.fee_tvl_ann,
        coalesce(f.fundamental_tier, 'UNAVAILABLE') as fundamental_tier
    from latest_tech t
    left join {{ ref('dim_asset') }} da on t.symbol = da.symbol and da.is_current = true
    left join {{ ref('asset_baseline_7d') }} b on t.symbol = b.symbol
    left join {{ ref('fact_sector_correlation') }} c on t.symbol = c.symbol and t.as_of_dt = c.as_of_dt
    left join latest_fundamental f on t.symbol = f.symbol
),
ranked as (
    select
        *,
        case when ret_30d is null then null
             when count(ret_30d) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when ret_30d is not null then 1 else 0 end order by ret_30d asc)
        end as rank_momentum,
        case when avg_taker_buy_7d is null then null
             when count(avg_taker_buy_7d) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when avg_taker_buy_7d is not null then 1 else 0 end order by avg_taker_buy_7d asc)
        end as rank_taker_flow,
        case when quote_vol_30d_avg is null then null
             when count(quote_vol_30d_avg) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when quote_vol_30d_avg is not null then 1 else 0 end order by quote_vol_30d_avg asc)
        end as rank_liquidity,
        case when vol_30d_ann is null then null
             when count(vol_30d_ann) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when vol_30d_ann is not null then 1 else 0 end order by vol_30d_ann desc)
        end as rank_low_vol,
        case when fees_30d_usd is null then null
             when count(fees_30d_usd) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when fees_30d_usd is not null then 1 else 0 end order by fees_30d_usd asc)
        end as rank_fees,
        case when fee_tvl_ann is null then null
             when count(fee_tvl_ann) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when fee_tvl_ann is not null then 1 else 0 end order by fee_tvl_ann asc)
        end as rank_fee_tvl
    from base
),
scored as (
    select
        *,
        ((case when rank_momentum is not null then 1 else 0 end)
         + (case when rank_taker_flow is not null then 1 else 0 end)
         + (case when rank_liquidity is not null then 1 else 0 end)
         + (case when rank_low_vol is not null then 1 else 0 end)) as market_factors_available,
        ((case when rank_momentum is not null then 1 else 0 end)
         + (case when rank_taker_flow is not null then 1 else 0 end)
         + (case when rank_liquidity is not null then 1 else 0 end)
         + (case when rank_low_vol is not null then 1 else 0 end)
         + (case when rank_fees is not null then 1 else 0 end)
         + (case when rank_fee_tvl is not null then 1 else 0 end)) as factors_available,
        -- Dùng trọng số nguyên 20/20/15/15/15/15 để tránh sai số IEEE-754 vượt 1.0.
        ((case when rank_momentum is not null then 20 else 0 end)
         + (case when rank_taker_flow is not null then 20 else 0 end)
         + (case when rank_liquidity is not null then 15 else 0 end)
         + (case when rank_low_vol is not null then 15 else 0 end)
         + (case when rank_fees is not null then 15 else 0 end)
         + (case when rank_fee_tvl is not null then 15 else 0 end)) as available_weight_sum,
        (coalesce(rank_momentum * 20.0, 0.0)
         + coalesce(rank_taker_flow * 20.0, 0.0)
         + coalesce(rank_liquidity * 15.0, 0.0)
         + coalesce(rank_low_vol * 15.0, 0.0)
         + coalesce(rank_fees * 15.0, 0.0)
         + coalesce(rank_fee_tvl * 15.0, 0.0)) as weighted_rank_sum
    from ranked
),
final_status as (
    select
        *,
        case when factors_available = 6 then 'RANKED'
             when market_factors_available >= 3 then 'PARTIAL'
             else 'NOT_RANKABLE' end as ranking_status,
        case when market_factors_available >= 3 and available_weight_sum > 0
             then least(1.0, greatest(0.0, weighted_rank_sum / cast(available_weight_sum as double)))
             else null end as composite_score_weighted,
        case when factors_available = 6
             then least(1.0, greatest(0.0, weighted_rank_sum / 100.0))
             else null end as strict_fundamental_score
    from scored
)
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(is_active as boolean) as is_active,
    cast(as_of_dt as date) as as_of_dt,
    cast(close as decimal(38,18)) as close,
    cast(ret_7d as double) as ret_7d,
    cast(ret_30d as double) as ret_30d,
    cast(vol_30d_ann as double) as vol_30d_ann,
    cast(quote_vol_30d_avg as double) as quote_vol_30d_avg,
    cast(avg_taker_buy_7d as double) as avg_taker_buy_7d,
    cast(beta_vs_btc_30d as double) as beta_vs_btc_30d,
    cast(residual_return_30d as double) as residual_return_30d,
    cast(fundamental_snapshot_dt as date) as fundamental_snapshot_dt,
    cast(fundamental_age_days as integer) as fundamental_age_days,
    cast(tvl_usd as decimal(38,18)) as tvl_usd,
    cast(fees_30d_usd as decimal(38,18)) as fees_30d_usd,
    cast(revenue_30d_usd as decimal(38,18)) as revenue_30d_usd,
    cast(fee_tvl_ann as double) as fee_tvl_ann,
    cast(fundamental_tier as varchar) as fundamental_tier,
    cast(rank_momentum as double) as rank_momentum,
    cast(rank_taker_flow as double) as rank_taker_flow,
    cast(rank_liquidity as double) as rank_liquidity,
    cast(rank_low_vol as double) as rank_low_vol,
    cast(rank_fees as double) as rank_fees,
    cast(rank_fee_tvl as double) as rank_fee_tvl,
    cast(factors_available as integer) as factors_available,
    cast(factors_available / 6.0 as double) as data_completeness,
    cast(composite_score_weighted as double) as composite_score_weighted,
    cast(strict_fundamental_score as double) as strict_fundamental_score,
    cast(ranking_status as varchar) as ranking_status,
    cast(
        case when ranking_status in ('RANKED', 'PARTIAL') and composite_score_weighted is not null
             then dense_rank() over (
                 partition by sector, case when ranking_status in ('RANKED', 'PARTIAL') then 1 else 0 end
                 order by composite_score_weighted desc
             )
             else null end as integer
    ) as sector_rank
from final_status
```

### 7.7 `dbt/models/gold/insight_sector.sql`

```sql
{{ config(materialized='table', tags=['gold', 'daily']) }}

with screener as (select * from {{ ref('screener_score') }}),
flow_anchor as (
    select max(bar_ts) as max_flow_ts
    from {{ ref('feature_orderflow_1h') }}
    where not is_missing and bar_ts <= {{ reference_utc() }}
),
flow_7d as (
    select f.symbol, f.bar_ts, f.sector, f.session_bucket, f.taker_buy_ratio,
           cast(f.quote_asset_volume as double) as quote_vol_usd
    from {{ ref('feature_orderflow_1h') }} f cross join flow_anchor fa
    where fa.max_flow_ts is not null and not f.is_missing
      and f.bar_ts > fa.max_flow_ts - interval '168 hours'
      and f.bar_ts <= fa.max_flow_ts
),
session_agg as (
    select
        sector,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'Asia') as asia_avg_taker_buy_7d,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'Europe') as europe_avg_taker_buy_7d,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'US') as us_avg_taker_buy_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'Asia')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as asia_quote_vol_share_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'Europe')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as europe_quote_vol_share_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'US')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as us_quote_vol_share_7d
    from flow_7d
    group by sector
),
sector_agg as (
    select
        sector, max(as_of_dt) as as_of_dt,
        count(*) as asset_count,
        count(*) filter (where ranking_status = 'RANKED') as ranked_count,
        count(*) filter (where ranking_status = 'PARTIAL') as partial_count,
        count(*) filter (where ranking_status = 'NOT_RANKABLE') as not_rankable_count,
        count(tvl_usd) as tvl_reporting_assets,
        count(fees_30d_usd) as fees_reporting_assets,
        sum(tvl_usd) as total_tvl_usd,
        sum(fees_30d_usd) as total_fees_30d_usd,
        sum(revenue_30d_usd) as total_revenue_30d_usd,
        avg(ret_7d order by symbol) as avg_ret_7d,
        avg(ret_30d order by symbol) as avg_ret_30d,
        avg(residual_return_30d order by symbol) as avg_residual_return_30d,
        avg(beta_vs_btc_30d order by symbol) as avg_beta_vs_btc_30d,
        avg(avg_taker_buy_7d order by symbol) as avg_taker_buy_7d
    from screener
    group by sector
)
select
    cast(s.sector as varchar) as sector,
    cast(s.as_of_dt as date) as as_of_dt,
    cast(s.asset_count as integer) as asset_count,
    cast(s.ranked_count as integer) as ranked_count,
    cast(s.partial_count as integer) as partial_count,
    cast(s.not_rankable_count as integer) as not_rankable_count,
    cast(s.tvl_reporting_assets as integer) as tvl_reporting_assets,
    cast(s.fees_reporting_assets as integer) as fees_reporting_assets,
    cast(s.total_tvl_usd as decimal(38,18)) as total_tvl_usd,
    cast(s.total_fees_30d_usd as decimal(38,18)) as total_fees_30d_usd,
    cast(s.total_revenue_30d_usd as decimal(38,18)) as total_revenue_30d_usd,
    cast({{ safe_ratio('s.total_fees_30d_usd * 12.0', 's.total_tvl_usd') }} as double) as sector_fee_tvl_ann,
    cast(s.avg_ret_7d as double) as avg_ret_7d,
    cast(s.avg_ret_30d as double) as avg_ret_30d,
    cast(s.avg_residual_return_30d as double) as avg_residual_return_30d,
    cast(s.avg_beta_vs_btc_30d as double) as avg_beta_vs_btc_30d,
    cast(s.avg_taker_buy_7d as double) as avg_taker_buy_7d,
    cast(sa.asia_avg_taker_buy_7d as double) as asia_avg_taker_buy_7d,
    cast(sa.europe_avg_taker_buy_7d as double) as europe_avg_taker_buy_7d,
    cast(sa.us_avg_taker_buy_7d as double) as us_avg_taker_buy_7d,
    cast(sa.asia_quote_vol_share_7d as double) as asia_quote_vol_share_7d,
    cast(sa.europe_quote_vol_share_7d as double) as europe_quote_vol_share_7d,
    cast(sa.us_quote_vol_share_7d as double) as us_quote_vol_share_7d
from sector_agg s
left join session_agg sa on s.sector = sa.sector
```

### 7.8 `dbt/models/gold/schema.yml` (Data Contracts `enforced: true`)

```yaml
version: 2

models:
  - name: fact_price_1h
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, bar_ts]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: bar_ts, data_type: timestamptz, data_tests: [not_null]}
      - {name: close_time, data_type: timestamptz, data_tests: [not_null]}
      - {name: bar_date, data_type: date, data_tests: [not_null]}
      - {name: open, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: high, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: low, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: close, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: volume, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: quote_asset_volume, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: number_of_trades, data_type: bigint, data_tests: [non_negative]}
      - {name: prev_close_1h, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: pct_return_1h, data_type: double}
      - {name: _ingested_at, data_type: timestamptz, data_tests: [not_null]}

  - name: feature_orderflow_1h
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, bar_ts]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: bar_ts, data_type: timestamptz, data_tests: [not_null]}
      - {name: bar_date, data_type: date, data_tests: [not_null]}
      - name: session_bucket
        data_type: varchar
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [Asia, Europe, US]}}
      - {name: is_missing, data_type: boolean, data_tests: [not_null]}
      - {name: quote_asset_volume, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: number_of_trades, data_type: bigint, data_tests: [non_negative]}
      - {name: pct_return_1h, data_type: double}
      - {name: taker_buy_ratio, data_type: double, data_tests: [ratio_bounds]}
      - {name: taker_sell_quote_vol, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: net_taker_flow_usd, data_type: "decimal(38,18)"}
      - {name: avg_trade_size_usd, data_type: double, data_tests: [non_negative]}
      - {name: vol_zscore_24h, data_type: double}
      - {name: _ingested_at, data_type: timestamptz}

  - name: asset_baseline_7d
    config: {contract: {enforced: true}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null, unique]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: as_of_bar_ts, data_type: timestamptz, data_tests: [not_null]}
      - {name: bars_available_7d, data_type: integer, data_tests: [not_null, non_negative]}
      - name: baseline_status
        data_type: varchar
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [READY, WARMUP]}}
      - {name: avg_vol_5m_usd, data_type: double, data_tests: [non_negative]}
      - {name: std_vol_5m_usd, data_type: double, data_tests: [non_negative]}
      - {name: avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: std_taker_buy_7d, data_type: double, data_tests: [non_negative]}
      - {name: hourly_ret_std_7d, data_type: double, data_tests: [non_negative]}
      - {name: avg_trade_size_7d, data_type: double, data_tests: [non_negative]}

  - name: fact_price_daily
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, bar_date]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: bar_date, data_type: date, data_tests: [not_null]}
      - {name: bar_ts, data_type: timestamptz, data_tests: [not_null]}
      - {name: close_time, data_type: timestamptz, data_tests: [not_null]}
      - {name: open, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: high, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: low, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: close, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: volume, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: quote_asset_volume, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: number_of_trades, data_type: bigint, data_tests: [non_negative]}
      - {name: taker_buy_ratio, data_type: double, data_tests: [ratio_bounds]}
      - {name: pct_return_1d, data_type: double}
      - {name: okx_close, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: okx_close_diff_pct, data_type: double, data_tests: [non_negative]}
      - {name: has_okx_reconciliation, data_type: boolean, data_tests: [not_null]}
      - {name: _ingested_at, data_type: timestamptz, data_tests: [not_null]}

  - name: feature_technical_daily
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, bar_date]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: bar_date, data_type: date, data_tests: [not_null]}
      - {name: close, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: ret_1d, data_type: double}
      - {name: ret_7d, data_type: double}
      - {name: ret_30d, data_type: double}
      - {name: ma_7, data_type: double, data_tests: [non_negative]}
      - {name: ma_30, data_type: double, data_tests: [non_negative]}
      - {name: dist_from_ma30_pct, data_type: double}
      - {name: vol_30d_ann, data_type: double, data_tests: [non_negative]}
      - {name: quote_vol_30d_avg, data_type: double, data_tests: [non_negative]}
      - {name: drawdown_90d, data_type: double}
      - {name: bars_history_count, data_type: integer, data_tests: [not_null, non_negative]}

  - name: fact_protocol_fundamental
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, snapshot_dt]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: snapshot_dt, data_type: date, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: tvl_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: tvl_status, data_type: varchar, data_tests: [not_null]}
      - {name: fees_24h_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: fees_24h_status, data_type: varchar, data_tests: [not_null]}
      - {name: fees_7d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: fees_7d_status, data_type: varchar, data_tests: [not_null]}
      - {name: fees_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: fees_30d_status, data_type: varchar, data_tests: [not_null]}
      - {name: revenue_24h_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: revenue_24h_status, data_type: varchar, data_tests: [not_null]}
      - {name: revenue_7d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: revenue_7d_status, data_type: varchar, data_tests: [not_null]}
      - {name: revenue_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: revenue_30d_status, data_type: varchar, data_tests: [not_null]}
      - {name: fee_tvl_ann, data_type: double, data_tests: [non_negative]}
      - {name: rev_tvl_ann, data_type: double, data_tests: [non_negative]}
      - {name: rev_to_fee_ratio, data_type: double, data_tests: [non_negative]}
      - {name: ps_fees_ann, data_type: double}
      - {name: ps_rev_ann, data_type: double}
      - {name: fundamental_coverage_ratio, data_type: double, data_tests: [not_null, ratio_bounds]}
      - name: fundamental_tier
        data_type: varchar
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [FULL, PARTIAL, NON_DEFI_OR_UNMAPPED, UNAVAILABLE]}}
      - {name: _ingested_at, data_type: timestamptz, data_tests: [not_null]}

  - name: fact_sector_correlation
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, as_of_dt]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: as_of_dt, data_type: date, data_tests: [not_null]}
      - {name: pair_days_30d, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: corr_vs_btc_30d, data_type: double}
      - {name: beta_vs_btc_30d, data_type: double}
      - {name: ret_30d, data_type: double}
      - {name: btc_ret_30d, data_type: double}
      - {name: residual_return_30d, data_type: double}

  - name: fact_sector_corr_matrix
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [sector_a, sector_b, as_of_dt]}}
    columns:
      - {name: sector_a, data_type: varchar, data_tests: [not_null]}
      - {name: sector_b, data_type: varchar, data_tests: [not_null]}
      - {name: as_of_dt, data_type: date, data_tests: [not_null]}
      - {name: pair_days_30d, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: sector_corr_30d, data_type: double}

  - name: screener_score
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [symbol, as_of_dt]}}
    columns:
      - {name: symbol, data_type: varchar, data_tests: [not_null]}
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: is_active, data_type: boolean, data_tests: [not_null]}
      - {name: as_of_dt, data_type: date, data_tests: [not_null]}
      - {name: close, data_type: "decimal(38,18)", data_tests: [not_null, non_negative]}
      - {name: ret_7d, data_type: double}
      - {name: ret_30d, data_type: double}
      - {name: vol_30d_ann, data_type: double, data_tests: [non_negative]}
      - {name: quote_vol_30d_avg, data_type: double, data_tests: [non_negative]}
      - {name: avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: beta_vs_btc_30d, data_type: double}
      - {name: residual_return_30d, data_type: double}
      - {name: fundamental_snapshot_dt, data_type: date}
      - {name: fundamental_age_days, data_type: integer, data_tests: [non_negative]}
      - {name: tvl_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: fees_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: revenue_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: fee_tvl_ann, data_type: double, data_tests: [non_negative]}
      - name: fundamental_tier
        data_type: varchar
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [FULL, PARTIAL, NON_DEFI_OR_UNMAPPED, UNAVAILABLE]}}
      - {name: rank_momentum, data_type: double, data_tests: [ratio_bounds]}
      - {name: rank_taker_flow, data_type: double, data_tests: [ratio_bounds]}
      - {name: rank_liquidity, data_type: double, data_tests: [ratio_bounds]}
      - {name: rank_low_vol, data_type: double, data_tests: [ratio_bounds]}
      - {name: rank_fees, data_type: double, data_tests: [ratio_bounds]}
      - {name: rank_fee_tvl, data_type: double, data_tests: [ratio_bounds]}
      - {name: factors_available, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: data_completeness, data_type: double, data_tests: [not_null, ratio_bounds]}
      - {name: composite_score_weighted, data_type: double, data_tests: [ratio_bounds]}
      - {name: strict_fundamental_score, data_type: double, data_tests: [ratio_bounds]}
      - name: ranking_status
        data_type: varchar
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [RANKED, PARTIAL, NOT_RANKABLE]}}
      - {name: sector_rank, data_type: integer, data_tests: [non_negative]}

  - name: insight_sector
    config: {contract: {enforced: true}}
    data_tests:
      - unique_grain: {arguments: {columns: [sector, as_of_dt]}}
    columns:
      - {name: sector, data_type: varchar, data_tests: [not_null]}
      - {name: as_of_dt, data_type: date, data_tests: [not_null]}
      - {name: asset_count, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: ranked_count, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: partial_count, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: not_rankable_count, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: tvl_reporting_assets, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: fees_reporting_assets, data_type: integer, data_tests: [not_null, non_negative]}
      - {name: total_tvl_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: total_fees_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: total_revenue_30d_usd, data_type: "decimal(38,18)", data_tests: [non_negative]}
      - {name: sector_fee_tvl_ann, data_type: double, data_tests: [non_negative]}
      - {name: avg_ret_7d, data_type: double}
      - {name: avg_ret_30d, data_type: double}
      - {name: avg_residual_return_30d, data_type: double}
      - {name: avg_beta_vs_btc_30d, data_type: double}
      - {name: avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: asia_avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: europe_avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: us_avg_taker_buy_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: asia_quote_vol_share_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: europe_quote_vol_share_7d, data_type: double, data_tests: [ratio_bounds]}
      - {name: us_quote_vol_share_7d, data_type: double, data_tests: [ratio_bounds]}
```

---

## 8. Phần E — Freshness 2 lớp & Ops Models

### 8.1 `dbt/models/bronze/sources.yml` (Lớp A — Dataset-Level `dbt source freshness`)

```yaml
version: 2

sources:
  - name: lake_bronze
    description: Bronze Parquet partitions in the local or object-storage data lake.
    config:
      enabled: "{{ target.name != 'smoke' }}"
    tables:
      - name: binance_ohlcv_1h
        meta:
          external_location: "read_parquet('{{ var('lake_root', '/data/lake') | replace('\\\\', '/') }}/bronze/binance_ohlcv_1h/dt=*/part-0.parquet', hive_partitioning=true)"
        config:
          loaded_at_field: close_time
          freshness:
            warn_after: {count: 90, period: minute}
            error_after: {count: 180, period: minute}

      - name: binance_ohlcv_1d
        meta:
          external_location: "read_parquet('{{ var('lake_root', '/data/lake') | replace('\\\\', '/') }}/bronze/binance_ohlcv_1d/dt=*/part-0.parquet', hive_partitioning=true)"
        config:
          loaded_at_field: close_time
          freshness:
            warn_after: {count: 26, period: hour}
            error_after: {count: 48, period: hour}

      - name: okx_ohlcv_1d
        meta:
          external_location: "read_parquet('{{ var('lake_root', '/data/lake') | replace('\\\\', '/') }}/bronze/okx_ohlcv_1d/dt=*/part-0.parquet', hive_partitioning=true)"
        config:
          loaded_at_field: close_time
          freshness:
            warn_after: {count: 26, period: hour}
            error_after: {count: 48, period: hour}

      - name: defillama_daily
        meta:
          external_location: "read_parquet('{{ var('lake_root', '/data/lake') | replace('\\\\', '/') }}/bronze/defillama_daily/dt=*/part-0.parquet', hive_partitioning=true)"
        config:
          loaded_at_field: _ingested_at
          freshness:
            warn_after: {count: 26, period: hour}
            error_after: {count: 48, period: hour}
```

### 8.2 `dbt/models/ops/ops_symbol_freshness.sql` (Lớp B — Bắt *Silent Stale Symbol*)

```sql
{{ config(materialized='table', tags=['ops', 'hourly', 'daily']) }}

with ref_clock as (select {{ reference_utc() }} as reference_utc),
active_assets as (
    select symbol, sector, okx_inst_id, is_active
    from {{ ref('dim_asset') }}
    where is_current = true and is_active = true
),
latest_1h as (
    select symbol, max(bar_ts) as last_bar_ts, max(close_time) as last_close_time,
           max(_ingested_at) as last_ingested_at, count(*) as row_count
    from {{ ref('stg_ohlcv_1h') }} group by symbol
),
latest_1d as (
    select symbol, max(bar_ts) as last_bar_ts, max(close_time) as last_close_time,
           max(_ingested_at) as last_ingested_at, count(*) as row_count
    from {{ ref('stg_ohlcv_1d') }} group by symbol
),
latest_okx_1d as (
    select symbol, max(bar_ts) as last_bar_ts, max(close_time) as last_close_time,
           max(_ingested_at) as last_ingested_at, count(*) as row_count
    from {{ ref('stg_okx_ohlcv_1d') }} group by symbol
),
latest_defillama as (
    select symbol, cast(max(snapshot_dt) as timestamptz) as last_bar_ts,
           max(_ingested_at) as last_close_time, max(_ingested_at) as last_ingested_at,
           count(*) as row_count
    from {{ ref('stg_protocol_fundamental') }} group by symbol
),
combined as (
    select 'binance_ohlcv_1h' as dataset, a.symbol, a.sector, true as is_configured,
           90 as warn_threshold_minutes, 180 as error_threshold_minutes,
           l.last_bar_ts, l.last_close_time, l.last_ingested_at, coalesce(l.row_count, 0) as row_count
    from active_assets a left join latest_1h l on a.symbol = l.symbol
    union all
    select 'binance_ohlcv_1d', a.symbol, a.sector, true, 1560, 2880,
           l.last_bar_ts, l.last_close_time, l.last_ingested_at, coalesce(l.row_count, 0)
    from active_assets a left join latest_1d l on a.symbol = l.symbol
    union all
    select 'okx_ohlcv_1d', a.symbol, a.sector,
           (a.okx_inst_id is not null and trim(a.okx_inst_id) <> ''), 1560, 2880,
           l.last_bar_ts, l.last_close_time, l.last_ingested_at, coalesce(l.row_count, 0)
    from active_assets a left join latest_okx_1d l on a.symbol = l.symbol
    union all
    select 'defillama_daily', a.symbol, a.sector, true, 1560, 2880,
           l.last_bar_ts, l.last_close_time, l.last_ingested_at, coalesce(l.row_count, 0)
    from active_assets a left join latest_defillama l on a.symbol = l.symbol
),
lagged as (
    select
        c.*, rc.reference_utc,
        case when c.last_close_time is not null then datediff('minute', c.last_close_time, rc.reference_utc) else null end as market_lag_minutes,
        case when c.last_ingested_at is not null then datediff('minute', c.last_ingested_at, rc.reference_utc) else null end as ingest_lag_minutes
    from combined c cross join ref_clock rc
)
select
    cast(dataset as varchar) as dataset,
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(is_configured as boolean) as is_configured,
    cast(reference_utc as timestamptz) as reference_utc,
    cast(last_bar_ts as timestamptz) as last_bar_ts,
    cast(last_close_time as timestamptz) as last_close_time,
    cast(last_ingested_at as timestamptz) as last_ingested_at,
    cast(row_count as bigint) as row_count,
    cast(market_lag_minutes as bigint) as market_lag_minutes,
    cast(ingest_lag_minutes as bigint) as ingest_lag_minutes,
    cast(
        case
            when not is_configured then 'NOT_CONFIGURED'
            when last_close_time is null then 'STALE_ERROR'
            when market_lag_minutes > error_threshold_minutes then 'STALE_ERROR'
            when market_lag_minutes > warn_threshold_minutes then 'WARN'
            else 'OK'
        end as varchar
    ) as freshness_status
from lagged
```

### 8.3 `dbt/models/ops/ops_quality_summary.sql`

```sql
{{ config(materialized='table', tags=['ops', 'daily']) }}

with freshness_agg as (
    select
        dataset,
        max(reference_utc) as reference_utc,
        count(*) filter (where is_configured) as configured_symbols,
        count(*) filter (where is_configured and row_count > 0) as symbols_with_data,
        count(*) filter (where freshness_status = 'OK') as ok_symbols,
        count(*) filter (where freshness_status = 'WARN') as warn_symbols,
        count(*) filter (where freshness_status = 'STALE_ERROR') as stale_error_symbols,
        max(market_lag_minutes) filter (where is_configured) as max_market_lag_minutes
    from {{ ref('ops_symbol_freshness') }}
    group by dataset
),
okx_outliers as (
    select
        count(*) filter (where has_okx_reconciliation) as okx_pairs_checked,
        count(*) filter (where has_okx_reconciliation and okx_close_diff_pct > 0.01) as okx_outliers_gt_1pct
    from {{ ref('fact_price_daily') }}
),
latest_defillama_dt as (
    select max(snapshot_dt) as max_snapshot_dt
    from {{ ref('stg_protocol_fundamental') }}
),
defillama_metrics as (
    -- Tính trên snapshot mới nhất (tránh cộng dồn tuyến tính qua các ngày).
    select
        count(*) filter (where tvl_status = 'ok')
        + count(*) filter (where fees_24h_status = 'ok')
        + count(*) filter (where fees_7d_status = 'ok')
        + count(*) filter (where fees_30d_status = 'ok')
        + count(*) filter (where revenue_24h_status = 'ok')
        + count(*) filter (where revenue_7d_status = 'ok')
        + count(*) filter (where revenue_30d_status = 'ok') as ok_metrics_total,
        count(*) filter (where tvl_status = 'partial')
        + count(*) filter (where fees_24h_status = 'partial')
        + count(*) filter (where fees_7d_status = 'partial')
        + count(*) filter (where fees_30d_status = 'partial')
        + count(*) filter (where revenue_24h_status = 'partial')
        + count(*) filter (where revenue_7d_status = 'partial')
        + count(*) filter (where revenue_30d_status = 'partial') as partial_metrics_total
    from {{ ref('stg_protocol_fundamental') }} f
    cross join latest_defillama_dt l
    where f.snapshot_dt = l.max_snapshot_dt
)
select
    cast(f.dataset as varchar) as dataset,
    cast(f.reference_utc as timestamptz) as reference_utc,
    cast(f.configured_symbols as integer) as configured_symbols,
    cast(f.symbols_with_data as integer) as symbols_with_data,
    cast(f.ok_symbols as integer) as ok_symbols,
    cast(f.warn_symbols as integer) as warn_symbols,
    cast(f.stale_error_symbols as integer) as stale_error_symbols,
    cast(f.max_market_lag_minutes as bigint) as max_market_lag_minutes,
    cast(case when f.dataset = 'okx_ohlcv_1d' then o.okx_pairs_checked else null end as bigint) as okx_pairs_checked,
    cast(case when f.dataset = 'okx_ohlcv_1d' then o.okx_outliers_gt_1pct else null end as bigint) as okx_outliers_gt_1pct,
    cast(case when f.dataset = 'defillama_daily' then d.ok_metrics_total else null end as bigint) as defillama_ok_metrics,
    cast(case when f.dataset = 'defillama_daily' then d.partial_metrics_total else null end as bigint) as defillama_partial_metrics
from freshness_agg f
cross join okx_outliers o
cross join defillama_metrics d
```

### 8.4 `dbt/models/ops/schema.yml`

```yaml
version: 2

models:
  - name: ops_symbol_freshness
    data_tests:
      - unique_grain: {arguments: {columns: [dataset, symbol]}}
    columns:
      - {name: dataset, data_tests: [not_null]}
      - {name: symbol, data_tests: [not_null]}
      - {name: is_configured, data_tests: [not_null]}
      - {name: reference_utc, data_tests: [not_null]}
      - name: freshness_status
        data_tests:
          - not_null
          - accepted_values: {arguments: {values: [OK, WARN, STALE_ERROR, NOT_CONFIGURED]}}

  - name: ops_quality_summary
    columns:
      - {name: dataset, data_tests: [not_null, unique]}
      - {name: configured_symbols, data_tests: [not_null, non_negative]}
      - {name: symbols_with_data, data_tests: [not_null, non_negative]}
      - {name: stale_error_symbols, data_tests: [not_null, non_negative]}
```

---

## 9. Phần F — Singular Tests, dbt Unit Tests, CI Idempotency & Integration Tests

### 9.1 Các Singular Tests (`dbt/tests/assert_*.sql`)

#### `dbt/tests/assert_binance_okx_close_diff.sql` (`warn` + `store_failures`)
```sql
{{ config(enabled=target.name != 'smoke', severity='warn', store_failures=true) }}

select symbol, bar_date, close as binance_close, okx_close, okx_close_diff_pct
from {{ ref('fact_price_daily') }}
where has_okx_reconciliation = true and okx_close_diff_pct > 0.01
```

#### `dbt/tests/assert_gold_ranking_no_fake_zero.sql` (`error`)
```sql
{{ config(enabled=target.name != 'smoke') }}

select symbol, sector, as_of_dt, ranking_status, factors_available, fees_30d_usd, fee_tvl_ann
from {{ ref('screener_score') }}
where (ranking_status = 'RANKED' and (fees_30d_usd is null or fee_tvl_ann is null or factors_available < 6))
   or (fundamental_tier = 'NON_DEFI_OR_UNMAPPED' and (tvl_usd is not null or fees_30d_usd is not null or fee_tvl_ann is not null))
   or (sector = 'Pay/Meme' and ranking_status = 'RANKED')
```

#### `dbt/tests/assert_no_stale_active_symbols.sql` (`error` khi `enforce_freshness=true`)
```sql
{{ config(enabled=target.name != 'smoke') }}

select dataset, symbol, last_close_time, reference_utc, market_lag_minutes, freshness_status
from {{ ref('ops_symbol_freshness') }}
where {{ 'true' if var('enforce_freshness', false) else 'false' }}
  and is_configured = true
  and freshness_status = 'STALE_ERROR'
```

---

### 9.2 `dbt/models/gold/unit_tests.yml` (4 dbt Native Unit Tests)

> Lưu ý cho DuckDB unit tests: mọi dict trong `expect.rows` phải khai báo **cùng tập tên cột** để câu `UNION ALL` nội bộ của dbt khớp số cột.

```yaml
version: 2

unit_tests:
  - name: test_fact_price_1h_gap_returns_null
    model: fact_price_1h
    overrides:
      macros: {is_incremental: false}
    given:
      - input: ref('stg_ohlcv_1h')
        rows:
          - {symbol: BTC, venue: binance, interval: 1h, bar_ts: "2026-12-05 00:00:00+00", close_time: "2026-12-05 00:59:59.999+00", bar_date: "2026-12-05", open: 100.0, high: 105.0, low: 99.0, close: 100.0, volume: 10.0, quote_asset_volume: 1000.0, number_of_trades: 50, _ingested_at: "2026-12-05 03:00:00+00"}
          - {symbol: BTC, venue: binance, interval: 1h, bar_ts: "2026-12-05 01:00:00+00", close_time: "2026-12-05 01:59:59.999+00", bar_date: "2026-12-05", open: 100.0, high: 112.0, low: 100.0, close: 110.0, volume: 12.0, quote_asset_volume: 1320.0, number_of_trades: 60, _ingested_at: "2026-12-05 03:00:00+00"}
          - {symbol: BTC, venue: binance, interval: 1h, bar_ts: "2026-12-05 03:00:00+00", close_time: "2026-12-05 03:59:59.999+00", bar_date: "2026-12-05", open: 110.0, high: 125.0, low: 110.0, close: 121.0, volume: 15.0, quote_asset_volume: 1815.0, number_of_trades: 70, _ingested_at: "2026-12-05 04:05:00+00"}
      - input: ref('dim_asset')
        rows:
          - {symbol: BTC, sector: Layer1, is_current: true}
    expect:
      rows:
        - {symbol: BTC, sector: Layer1, bar_ts: "2026-12-05 00:00:00+00", pct_return_1h: null}
        - {symbol: BTC, sector: Layer1, bar_ts: "2026-12-05 01:00:00+00", pct_return_1h: 0.1}
        - {symbol: BTC, sector: Layer1, bar_ts: "2026-12-05 03:00:00+00", pct_return_1h: null}

  - name: test_feature_orderflow_1h_sessions_and_missing_bounds
    model: feature_orderflow_1h
    overrides:
      macros: {is_incremental: false}
    given:
      - input: ref('dim_time_spine_1h')
        rows:
          - {bar_ts: "2026-12-05 07:00:00+00", bar_date: "2026-12-05", session_bucket: Asia}
          - {bar_ts: "2026-12-05 08:00:00+00", bar_date: "2026-12-05", session_bucket: Europe}
          - {bar_ts: "2026-12-05 16:00:00+00", bar_date: "2026-12-05", session_bucket: US}
      - input: ref('stg_ohlcv_1h')
        rows:
          - {symbol: BTC, bar_ts: "2026-12-05 07:00:00+00", taker_buy_base_vol: 6.0, taker_buy_quote_vol: 600.0, taker_buy_ratio: 0.6, _ingested_at: "2026-12-05 17:05:00+00"}
          - {symbol: BTC, bar_ts: "2026-12-05 16:00:00+00", taker_buy_base_vol: 4.0, taker_buy_quote_vol: 400.0, taker_buy_ratio: 0.4, _ingested_at: "2026-12-05 17:05:00+00"}
          - {symbol: NEWCOIN, bar_ts: "2026-12-05 16:00:00+00", taker_buy_base_vol: 5.0, taker_buy_quote_vol: 500.0, taker_buy_ratio: 0.5, _ingested_at: "2026-12-05 17:05:00+00"}
      - input: ref('fact_price_1h')
        rows:
          - {symbol: BTC, bar_ts: "2026-12-05 07:00:00+00", close: 100.0, volume: 10.0, quote_asset_volume: 1000.0, number_of_trades: 10, pct_return_1h: null}
          - {symbol: BTC, bar_ts: "2026-12-05 16:00:00+00", close: 100.0, volume: 10.0, quote_asset_volume: 1000.0, number_of_trades: 20, pct_return_1h: null}
          - {symbol: NEWCOIN, bar_ts: "2026-12-05 16:00:00+00", close: 10.0, volume: 100.0, quote_asset_volume: 1000.0, number_of_trades: 25, pct_return_1h: null}
      - input: ref('dim_asset')
        rows:
          - {symbol: BTC, sector: Layer1, is_current: true}
          - {symbol: NEWCOIN, sector: DeFi, is_current: true}
    expect:
      rows:
        - {symbol: BTC, bar_ts: "2026-12-05 07:00:00+00", session_bucket: Asia, is_missing: false, avg_trade_size_usd: 100.0}
        - {symbol: BTC, bar_ts: "2026-12-05 08:00:00+00", session_bucket: Europe, is_missing: true, avg_trade_size_usd: null}
        - {symbol: BTC, bar_ts: "2026-12-05 16:00:00+00", session_bucket: US, is_missing: false, avg_trade_size_usd: 50.0}
        - {symbol: NEWCOIN, bar_ts: "2026-12-05 16:00:00+00", session_bucket: US, is_missing: false, avg_trade_size_usd: 40.0}

  - name: test_fact_protocol_fundamental_null_and_tier_semantics
    model: fact_protocol_fundamental
    overrides:
      macros: {is_incremental: false}
    given:
      - input: ref('stg_protocol_fundamental')
        rows:
          - {symbol: UNI, snapshot_dt: "2026-12-05", sector: DeFi, tvl_usd: 1000.0, tvl_status: ok, fees_24h_usd: 1.0, fees_24h_status: ok, fees_7d_usd: 7.0, fees_7d_status: ok, fees_30d_usd: 50.0, fees_30d_status: ok, revenue_24h_usd: 0.5, revenue_24h_status: ok, revenue_7d_usd: 3.5, revenue_7d_status: ok, revenue_30d_usd: 25.0, revenue_30d_status: ok, _ingested_at: "2026-12-05 03:00:00+00"}
          - {symbol: AAVE, snapshot_dt: "2026-12-05", sector: DeFi, tvl_usd: 2000.0, tvl_status: ok, fees_24h_usd: null, fees_24h_status: partial, fees_7d_usd: null, fees_7d_status: partial, fees_30d_usd: null, fees_30d_status: partial, revenue_24h_usd: null, revenue_24h_status: partial, revenue_7d_usd: null, revenue_7d_status: partial, revenue_30d_usd: null, revenue_30d_status: partial, _ingested_at: "2026-12-05 03:00:00+00"}
          - {symbol: DOGE, snapshot_dt: "2026-12-05", sector: Pay/Meme, tvl_usd: null, tvl_status: not_configured, fees_24h_usd: null, fees_24h_status: not_configured, fees_7d_usd: null, fees_7d_status: not_configured, fees_30d_usd: null, fees_30d_status: not_configured, revenue_24h_usd: null, revenue_24h_status: not_configured, revenue_7d_usd: null, revenue_7d_status: not_configured, revenue_30d_usd: null, revenue_30d_status: not_configured, _ingested_at: "2026-12-05 03:00:00+00"}
    expect:
      rows:
        - {symbol: UNI, snapshot_dt: "2026-12-05", fee_tvl_ann: 0.6, rev_tvl_ann: 0.3, rev_to_fee_ratio: 0.5, ps_fees_ann: null, fundamental_tier: FULL}
        - {symbol: AAVE, snapshot_dt: "2026-12-05", fee_tvl_ann: null, rev_tvl_ann: null, rev_to_fee_ratio: null, ps_fees_ann: null, fundamental_tier: PARTIAL}
        - {symbol: DOGE, snapshot_dt: "2026-12-05", fee_tvl_ann: null, rev_tvl_ann: null, rev_to_fee_ratio: null, ps_fees_ann: null, fundamental_tier: NON_DEFI_OR_UNMAPPED}

  - name: test_screener_score_ranking_tiers_and_no_lookahead
    model: screener_score
    overrides:
      vars: {as_of_utc: "2026-12-11T23:59:59Z"}
    given:
      - input: ref('feature_technical_daily')
        rows:
          - {symbol: UNI, sector: DeFi, bar_date: "2026-12-11", close: 10.0, ret_7d: 0.05, ret_30d: 0.20, vol_30d_ann: 0.60, quote_vol_30d_avg: 1000000.0, drawdown_90d: -0.1, bars_history_count: 100}
          - {symbol: DOGE, sector: Pay/Meme, bar_date: "2026-12-11", close: 0.2, ret_7d: 0.01, ret_30d: 0.10, vol_30d_ann: 0.90, quote_vol_30d_avg: 5000000.0, drawdown_90d: -0.2, bars_history_count: 100}
          - {symbol: NEWX, sector: Infra, bar_date: "2026-12-11", close: 1.0, ret_7d: null, ret_30d: null, vol_30d_ann: null, quote_vol_30d_avg: null, drawdown_90d: 0.0, bars_history_count: 5}
      - input: ref('dim_asset')
        rows:
          - {symbol: UNI, sector: DeFi, is_active: true, is_current: true}
          - {symbol: DOGE, sector: Pay/Meme, is_active: true, is_current: true}
          - {symbol: NEWX, sector: Infra, is_active: true, is_current: true}
      - input: ref('asset_baseline_7d')
        rows:
          - {symbol: UNI, avg_taker_buy_7d: 0.55}
          - {symbol: DOGE, avg_taker_buy_7d: 0.48}
          - {symbol: NEWX, avg_taker_buy_7d: 0.50}
      - input: ref('fact_sector_correlation')
        rows:
          - {symbol: UNI, as_of_dt: "2026-12-11", beta_vs_btc_30d: 1.1, corr_vs_btc_30d: 0.7, residual_return_30d: 0.08}
          - {symbol: DOGE, as_of_dt: "2026-12-11", beta_vs_btc_30d: 1.4, corr_vs_btc_30d: 0.8, residual_return_30d: -0.02}
          - {symbol: NEWX, as_of_dt: "2026-12-11", beta_vs_btc_30d: null, corr_vs_btc_30d: null, residual_return_30d: null}
      - input: ref('fact_protocol_fundamental')
        rows:
          - {symbol: UNI, snapshot_dt: "2026-12-05", tvl_usd: 1000.0, tvl_status: ok, fees_30d_usd: 50.0, fees_30d_status: ok, revenue_30d_usd: 25.0, revenue_30d_status: ok, fee_tvl_ann: 0.6, rev_tvl_ann: 0.3, fundamental_tier: FULL}
          - {symbol: UNI, snapshot_dt: "2026-12-12", tvl_usd: 9999.0, tvl_status: ok, fees_30d_usd: 999.0, fees_30d_status: ok, revenue_30d_usd: 999.0, revenue_30d_status: ok, fee_tvl_ann: 1.2, rev_tvl_ann: 1.2, fundamental_tier: FULL}
          - {symbol: DOGE, snapshot_dt: "2026-12-05", tvl_usd: null, tvl_status: not_configured, fees_30d_usd: null, fees_30d_status: not_configured, revenue_30d_usd: null, revenue_30d_status: not_configured, fee_tvl_ann: null, rev_tvl_ann: null, fundamental_tier: NON_DEFI_OR_UNMAPPED}
    expect:
      rows:
        - {symbol: UNI, as_of_dt: "2026-12-11", fundamental_snapshot_dt: "2026-12-05", fundamental_age_days: 6, factors_available: 6, ranking_status: RANKED, composite_score_weighted: 1.0, strict_fundamental_score: 1.0, sector_rank: 1}
        - {symbol: DOGE, as_of_dt: "2026-12-11", fundamental_snapshot_dt: "2026-12-05", fundamental_age_days: 6, factors_available: 4, ranking_status: PARTIAL, composite_score_weighted: 1.0, strict_fundamental_score: null, sector_rank: 1}
        - {symbol: NEWX, as_of_dt: "2026-12-11", fundamental_snapshot_dt: null, fundamental_age_days: null, factors_available: 1, ranking_status: NOT_RANKABLE, composite_score_weighted: null, strict_fundamental_score: null, sector_rank: null}
```

---

### 9.3 `scripts/check_idempotency.py` (Kiểm chứng 2-pass SHA-256 cho CI & Local)

```python
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

CHECKED_TABLES: dict[str, tuple[str, ...]] = {
    "main_silver.stg_ohlcv_1h": ("symbol", "venue", "interval", "bar_ts"),
    "main_silver.stg_ohlcv_1d": ("symbol", "venue", "interval", "bar_ts"),
    "main_silver.stg_okx_ohlcv_1d": ("symbol", "venue", "interval", "bar_ts"),
    "main_silver.stg_protocol_fundamental": ("symbol", "snapshot_dt"),
    "main_silver.dim_time_spine_1h": ("bar_ts",),
    "main_gold.fact_price_1h": ("symbol", "bar_ts"),
    "main_gold.feature_orderflow_1h": ("symbol", "bar_ts"),
    "main_gold.asset_baseline_7d": ("symbol",),
    "main_gold.fact_price_daily": ("symbol", "bar_date"),
    "main_gold.feature_technical_daily": ("symbol", "bar_date"),
    "main_gold.fact_protocol_fundamental": ("symbol", "snapshot_dt"),
    "main_gold.fact_sector_correlation": ("symbol", "as_of_dt"),
    "main_gold.fact_sector_corr_matrix": ("sector_a", "sector_b", "as_of_dt"),
    "main_gold.screener_score": ("symbol", "as_of_dt"),
    "main_gold.insight_sector": ("sector", "as_of_dt"),
    "main_ops.ops_symbol_freshness": ("dataset", "symbol"),
    "main_ops.ops_quality_summary": ("dataset",),
}


def compute_table_fingerprints(db_path: Path) -> dict[str, dict[str, object]]:
    fingerprints: dict[str, dict[str, object]] = {}
    with duckdb.connect(str(db_path), read_only=True) as conn:
        for relation, order_cols in CHECKED_TABLES.items():
            cursor = conn.execute(f"SELECT * FROM {relation} ORDER BY {', '.join(order_cols)}")
            col_names = [desc[0] for desc in cursor.description]
            digest = hashlib.sha256(json.dumps(col_names).encode("utf-8"))
            rows = cursor.fetchall()
            for row in rows:
                line = json.dumps([str(v) if v is not None else None for v in row], separators=(",", ":"))
                digest.update(line.encode("utf-8") + b"\n")
            fingerprints[relation] = {"rows": len(rows), "sha256": digest.hexdigest()}
    return fingerprints


def run_dbt_build(
    project_dir: Path,
    duckdb_path: Path,
    lake_root: Path,
    target_path: Path,
    log_path: Path,
    as_of_utc: str | None = None,
    enforce_freshness: bool = False,
) -> subprocess.CompletedProcess[str]:
    executable = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if not executable:
        raise RuntimeError("dbt executable not found")
    dbt_vars: dict[str, object] = {"lake_root": lake_root.as_posix(), "enforce_freshness": enforce_freshness}
    if as_of_utc:
        dbt_vars["as_of_utc"] = as_of_utc
    return subprocess.run(
        [
            executable, "build",
            "--project-dir", str(project_dir), "--profiles-dir", str(project_dir),
            "--target", "dev", "--vars", json.dumps(dbt_vars), "--target-path", str(target_path),
        ],
        env={
            **os.environ,
            "DUCKDB_PATH": str(duckdb_path),
            "DBT_LOG_PATH": str(log_path),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "TZ": "UTC",
        },
        capture_output=True, text=True, timeout=300,
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--project-dir", type=Path, default=Path("dbt"))
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--as-of-utc", type=str, default=None)
    parser.add_argument("--enforce-freshness", action="store_true")
    args = parser.parse_args()

    work_dir = args.work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    db_path = work_dir / "idempotency.duckdb"
    if db_path.exists():
        db_path.unlink()

    digests = []
    for attempt in (1, 2):
        res = run_dbt_build(
            args.project_dir.resolve(), db_path, args.lake_root.resolve(),
            work_dir / f"target-{attempt}", work_dir / "logs",
            as_of_utc=args.as_of_utc, enforce_freshness=args.enforce_freshness,
        )
        if res.returncode != 0:
            sys.stderr.write(res.stdout + "\n" + res.stderr + "\n")
            return res.returncode
        digests.append(compute_table_fingerprints(db_path))

    mismatches = {t: {"pass1": digests[0][t], "pass2": digests[1][t]} for t in CHECKED_TABLES if digests[0][t] != digests[1][t]}
    if mismatches:
        sys.stderr.write("IDEMPOTENCY MISMATCH:\n" + json.dumps(mismatches, indent=2) + "\n")
        return 1
    print(f"IDEMPOTENCY PASS: {len(CHECKED_TABLES)} Silver/Gold/Ops tables matched 100% across 2 builds.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```

### 9.4 Khung thiết kế Integration Tests Offline (`tests/integration/`)

Khi tự viết `test_dbt_silver.py` và `test_dbt_gold_and_freshness.py` (dựa trên mẫu [test_dbt_bronze.py](../../tests/integration/test_dbt_bronze.py)), chú ý **3 điểm kỹ thuật quan trọng**:
1. **Dùng `Decimal` thuần + `.quantize(Decimal("0.00000001"))`** khi tạo dữ liệu nến tổng hợp cho PyArrow `CANDLE_ARROW_SCHEMA` (`DECIMAL(38,18)`); tránh ép từ `float` vì PyArrow sẽ báo `ArrowInvalid: Rescaling Decimal value would cause data loss`.
2. **`test_dbt_silver.py`** bắt buộc kiểm đủ 6 ca:
   - Pass 1 → Pass 2 khớp SHA-256 và giữ nguyên kiểu `DECIMAL(38,18)`, `has_orderflow=False` trên OKX.
   - Correction cùng key với `_ingested_at` mới hơn → cập nhật đúng 1 dòng.
   - Replay receipt cũ hơn → **không** ghi đè correction mới.
   - Backfill mã `XYZ` có `bar_ts` và `_ingested_at` cũ hơn global max → vẫn nạp đủ.
   - Mã rời current universe → không bị xóa khỏi Silver.
   - Negative cases (`high < low`, status lạ, `close_time > _ingested_at`) → `dbt build` trả `returncode != 0`.
3. **`test_dbt_gold_and_freshness.py`** bắt buộc kiểm đủ 4 ca:
   - Mini-seed 3 mã (`BTC` Layer1, `UNI` DeFi, `DOGE` Pay/Meme) với 35 ngày `1d` + 48 giờ `1h` → 2-pass `compute_table_fingerprints` khớp 100%, `screener_score` phân loại `BTC/UNI = RANKED`, `DOGE = PARTIAL` (`strict_fundamental_score IS NULL`).
   - Cô lập `--target smoke` chỉ chạy đúng 1 model `platform_probe`.
   - Silent Stale Symbol (cắt bớt 8 giờ cuối của riêng `DOGE`) + `enforce_freshness=True` → `dbt build` fail và `ops_symbol_freshness` đánh dấu `DOGE = STALE_ERROR`.
   - `dbt source freshness` với timestamp động `datetime.now(UTC)`: fixture mới trả `returncode == 0`, fixture lùi 5 ngày trả `returncode != 0`.

---

## 10. Lệnh dự kiến sau khi có đủ model và script

Để chạy phần đã triển khai, dùng [bài thực hành](README.md). Những lệnh gọi unit test và script bên dưới cần bổ sung code trước.

```powershell
# 1. Thiết lập môi trường thực hành riêng (không đụng lake gốc & Postgres Serving)
$lake = (Resolve-Path '.local/phase1a/2026-12-05/lake' -ErrorAction Stop).Path.Replace('\', '/')
$practiceRoot = (New-Item -ItemType Directory -Force '.local/dbt-practice').FullName
$env:DUCKDB_PATH = "$practiceRoot/crypto_quant.duckdb"
$env:DBT_LOG_PATH = "$practiceRoot/logs"
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = 'false'
$env:TZ = 'UTC'
$vars = "{lake_root: '$($lake.Replace("'", "''"))', as_of_utc: '2026-12-12T10:50:00Z', enforce_freshness: true}"

# 2. Build & test theo từng slice (ví dụ PR 1 Silver)
.local/ci-venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target dev `
  --select +path:models/silver --vars $vars --target-path "$practiceRoot/target"

# 3. Kiểm chứng cô lập target smoke (Docker CI)
.local/ci-venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target smoke `
  --target-path "$practiceRoot/target-smoke"

# 4. Kiểm chứng dbt unit tests offline
.local/ci-venv/Scripts/dbt.exe test --project-dir dbt --profiles-dir dbt --target dev `
  --select "test_type:unit" --vars $vars --target-path "$practiceRoot/target"

# 5. Kiểm chứng 2-pass SHA-256 toàn bộ 17 bảng Silver/Gold/Ops (sau PR 4)
.local/ci-venv/Scripts/python.exe scripts/check_idempotency.py `
  --lake-root .local/phase1a/2026-12-05/lake `
  --work-dir "$practiceRoot/idempotency" `
  --as-of-utc 2026-12-12T10:50:00Z --enforce-freshness

# 6. Kiểm chứng toàn bộ pytest + ruff (Windows dùng cache riêng trong .local)
.local/ci-venv/Scripts/python.exe -m ruff check .
.local/ci-venv/Scripts/python.exe -m pytest -q -o cache_dir=.local/pytest-cache --basetemp=.local/pytest-tmp
```
