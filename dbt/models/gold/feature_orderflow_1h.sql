-- [Block 1] Cấu hình incremental delete+insert cho đặc trưng dòng tiền & vi cấu trúc 1h
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    on_schema_change='fail',
    tags=['gold', 'hourly']
) }}

-- [Block 2] Dựng khung trục thời gian liên tục từ giờ đầu tiên mỗi mã xuất hiện (không tạo is_missing trước listing)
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

-- [Block 3] Lùi cửa sổ 24h khi chạy incremental để rolling z-score khối lượng luôn chính xác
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

-- [Block 4] Tính dòng tiền mua/bán ròng, quy mô lệnh trung bình và thống kê rolling 24h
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
            partition by symbol order by bar_ts
            range between interval '23 hours' preceding and current row
        ) as vol_mean_24h,
        stddev_samp(cast(quote_asset_volume as double)) over (
            partition by symbol order by bar_ts
            range between interval '23 hours' preceding and current row
        ) as vol_std_24h,
        count(quote_asset_volume) over (
            partition by symbol order by bar_ts
            range between interval '23 hours' preceding and current row
        ) as vol_count_24h,
        _ingested_at
    from scoped
)

-- [Block 5] Tính vol_zscore_24h (yêu cầu >= 12 nến hợp lệ) và ép kiểu đúng contract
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
