-- [Block 1] Cấu hình warn + store_failures để lưu mọi outlier giá đóng cửa Binance vs OKX (> 1%) vào schema audit
{{ config(enabled=target.name != 'smoke', severity='warn', store_failures=true) }}

-- [Block 2] Tìm các cặp ngày có chênh lệch giá đóng cửa giữa Binance và OKX vượt ngưỡng 1%
with prices as (
    select *, max(bar_date) over () as latest_bar_date
    from {{ ref('fact_price_daily') }}
)
select symbol, bar_date, close as binance_close, okx_close, okx_close_diff_pct,
       case when close > okx_close then 'BINANCE' else 'OKX' end as higher_close_venue,
       latest_bar_date - bar_date as age_days,
       case when bar_date >= latest_bar_date - 4 then 'RECENT' else 'HISTORICAL' end as review_window
from prices
where has_okx_reconciliation = true and okx_close_diff_pct > 0.01
