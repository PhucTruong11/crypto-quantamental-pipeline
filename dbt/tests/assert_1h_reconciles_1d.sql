-- [Block 1] Cấu hình mức cảnh báo (warn) và tự lưu dòng lệch vào bảng audit để kiểm tra
{{ config(enabled=target.name != 'smoke', severity='warn', store_failures=true) }}

-- [Block 2] Gộp 24 nến 1h của những ngày đủ 24 giờ thành 1 nến ngày giả lập
with rollup_1h as (
    select
        symbol, bar_date,
        arg_min(open, bar_ts) as open_1h,
        arg_max(close, bar_ts) as close_1h,
        max(high) as high_1h,
        min(low) as low_1h,
        sum(volume) as volume_1h,
        sum(quote_asset_volume) as quote_vol_1h
    from {{ ref('stg_ohlcv_1h') }}
    group by symbol, bar_date
    having count(*) = 24
)

-- [Block 3] So khớp rollup 1h với nến ngày stg_ohlcv_1d (sai số cho phép <= 1e-8)
select
    r.symbol, r.bar_date,
    abs(r.open_1h - d.open) as open_diff,
    abs(r.close_1h - d.close) as close_diff,
    abs(r.high_1h - d.high) as high_diff,
    abs(r.low_1h - d.low) as low_diff,
    abs(r.volume_1h - d.volume) as volume_diff,
    abs(r.quote_vol_1h - d.quote_asset_volume) as quote_vol_diff
from rollup_1h r
inner join {{ ref('stg_ohlcv_1d') }} d on r.symbol = d.symbol and r.bar_date = d.bar_date
where abs(r.open_1h - d.open) > 0.00000001
   or abs(r.close_1h - d.close) > 0.00000001
   or abs(r.high_1h - d.high) > 0.00000001
   or abs(r.low_1h - d.low) > 0.00000001
   or abs(r.volume_1h - d.volume) > 0.00000001
   or abs(r.quote_vol_1h - d.quote_asset_volume) > 0.00000001
