-- [Block 1] Cấu hình incremental delete+insert cho bảng giá ngày kèm đối soát chéo OKX
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_date'],
    on_schema_change='fail',
    tags=['gold', 'daily']
) }}

-- [Block 2] Phạm vi incremental: bắt thay đổi từ cả Binance 1d lẫn OKX 1d và mở rộng +1 ngày cho pct_return_1d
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

-- [Block 3] Join Binance với OKX + dim_asset và lấy giá đóng ngày liền trước bằng LAG()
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

-- [Block 4] Tính pct_return_1d (chỉ khi liền kề đúng 1 ngày), độ lệch OKX % và ép kiểu đúng contract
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
