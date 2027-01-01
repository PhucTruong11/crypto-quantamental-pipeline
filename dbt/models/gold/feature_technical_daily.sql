-- [Block 1] Cấu hình bảng chỉ báo kỹ thuật ngày (Momentum, Trend, Volatility, Liquidity, Drawdown)
{{ config(materialized='table', tags=['gold', 'daily']) }}

-- [Block 2] Tính các cửa sổ trượt 7d, 30d, 90d theo đúng khoảng ngày lịch (RANGE INTERVAL, không dùng ROWS)
with base as (
    select
        symbol, sector, bar_date, close, quote_asset_volume, pct_return_1d,
        lag(bar_date, 7) over (partition by symbol order by bar_date) as bar_date_lag_7,
        lag(close, 7) over (partition by symbol order by bar_date) as close_lag_7,
        lag(bar_date, 30) over (partition by symbol order by bar_date) as bar_date_lag_30,
        lag(close, 30) over (partition by symbol order by bar_date) as close_lag_30,
        avg(cast(close as double)) over (
            partition by symbol order by bar_date
            range between interval '6 days' preceding and current row
        ) as raw_ma_7,
        count(close) over (
            partition by symbol order by bar_date
            range between interval '6 days' preceding and current row
        ) as cnt_7,
        avg(cast(close as double)) over (
            partition by symbol order by bar_date
            range between interval '29 days' preceding and current row
        ) as raw_ma_30,
        count(close) over (
            partition by symbol order by bar_date
            range between interval '29 days' preceding and current row
        ) as cnt_30,
        stddev_samp(pct_return_1d) over (
            partition by symbol order by bar_date
            range between interval '29 days' preceding and current row
        ) as ret_std_30d,
        count(pct_return_1d) over (
            partition by symbol order by bar_date
            range between interval '29 days' preceding and current row
        ) as ret_cnt_30d,
        avg(cast(quote_asset_volume as double)) over (
            partition by symbol order by bar_date
            range between interval '29 days' preceding and current row
        ) as raw_quote_vol_30d_avg,
        max(cast(close as double)) over (
            partition by symbol order by bar_date
            range between interval '89 days' preceding and current row
        ) as max_close_90d,
        count(close) over (
            partition by symbol order by bar_date
            range between interval '89 days' preceding and current row
        ) as cnt_90,
        row_number() over (partition by symbol order by bar_date) as bars_history_count
    from {{ ref('fact_price_daily') }}
)

-- [Block 3] Chuẩn hóa chỉ báo (trả NULL khi thiếu đủ số ngày tối thiểu) và ép kiểu đúng contract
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
