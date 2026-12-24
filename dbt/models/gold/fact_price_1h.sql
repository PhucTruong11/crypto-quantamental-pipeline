-- [Block 1] Cấu hình incremental delete+insert cho bảng giá 1h (khóa symbol + bar_ts)
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'bar_ts'],
    on_schema_change='fail',
    tags=['gold', 'hourly']
) }}

-- [Block 2] Phạm vi incremental: mở rộng +1h khi nến cũ bị sửa để tự tính lại pct_return_1h giờ kế tiếp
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

-- [Block 3] Join sector từ dim_asset và lấy giá đóng giờ liền trước bằng LAG()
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

-- [Block 4] Tính pct_return_1h (chỉ khi liền kề đúng 1 giờ, gap trả NULL) và ép kiểu đúng contract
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
