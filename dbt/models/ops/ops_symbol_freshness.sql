-- [Block 1] Bảng giám sát độ mới theo từng mã × từng nguồn (grain: symbol + dataset, bỏ tag hourly để không kéo bảng 1d/DeFi vào lượt giờ)
{{ config(materialized='table', tags=['ops', 'daily']) }}

with active_assets as (
    select
        symbol, sector, is_active,
        (okx_inst_id is not null and trim(okx_inst_id) <> '') as has_okx,
        (coalesce(tvl_slug, fees_slug, chain_name) is not null) as has_defi
    from {{ ref('dim_asset') }}
    where is_current = true and is_active = true
),

-- [Block 2] Lấy mốc đã đóng mới nhất của từng mã theo đủ 4 nguồn (không vượt reference_utc())
bn_1h as (
    select symbol, max(bar_ts) as latest_ts, max(_ingested_at) as latest_ingested_at
    from {{ ref('stg_ohlcv_1h') }}
    where bar_ts + interval '1 hour' <= {{ reference_utc() }}
    group by symbol
),
bn_1d as (
    select symbol, max(bar_ts) as latest_ts, max(_ingested_at) as latest_ingested_at
    from {{ ref('stg_ohlcv_1d') }}
    where bar_date < {{ utc_date(reference_utc()) }}
    group by symbol
),
okx_1d as (
    select symbol, max(bar_ts) as latest_ts, max(_ingested_at) as latest_ingested_at
    from {{ ref('stg_okx_ohlcv_1d') }}
    where bar_date < {{ utc_date(reference_utc()) }}
    group by symbol
),
defi as (
    select
        symbol,
        max(cast(snapshot_dt as timestamp) at time zone 'UTC') as latest_ts,
        max(_ingested_at) as latest_ingested_at
    from {{ ref('stg_protocol_fundamental') }}
    where snapshot_dt <= {{ utc_date(reference_utc()) }}
    group by symbol
),

-- [Block 3] Gộp đủ cả 4 nguồn (50 × 4 = 200 dòng) và tính độ trễ lag_hours so với reference_utc()
combined as (
    select
        a.symbol, a.sector, 'binance_ohlcv_1h' as dataset, true as is_configured,
        h.latest_ts, h.latest_ingested_at,
        datediff('hour', h.latest_ts, {{ reference_utc() }}) as lag_hours,
        2 as warn_hours, 4 as stale_hours
    from active_assets a
    left join bn_1h h on a.symbol = h.symbol

    -- Nến ngày của cả hai sàn có cùng biên đóng 00:00 UTC hôm sau, latest_ts vẫn là giờ mở.
    union all
    select
        a.symbol, a.sector, 'binance_ohlcv_1d' as dataset, true as is_configured,
        d.latest_ts, d.latest_ingested_at,
        datediff('hour', d.latest_ts + interval '24 hours', {{ reference_utc() }}) as lag_hours,
        30 as warn_hours, 48 as stale_hours
    from active_assets a
    left join bn_1d d on a.symbol = d.symbol

    union all
    select
        a.symbol, a.sector, 'okx_ohlcv_1d' as dataset, a.has_okx as is_configured,
        o.latest_ts, o.latest_ingested_at,
        datediff('hour', o.latest_ts + interval '24 hours', {{ reference_utc() }}) as lag_hours,
        30 as warn_hours, 48 as stale_hours
    from active_assets a
    left join okx_1d o on a.symbol = o.symbol

    union all
    select
        a.symbol, a.sector, 'defillama_daily' as dataset, a.has_defi as is_configured,
        f.latest_ts, f.latest_ingested_at,
        datediff('hour', f.latest_ts, {{ reference_utc() }}) as lag_hours,
        30 as warn_hours, 48 as stale_hours
    from active_assets a
    left join defi f on a.symbol = f.symbol
)

-- [Block 4] Gắn trạng thái FRESH / WARN / STALE / NOT_CONFIGURED và ép kiểu đúng contract
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(dataset as varchar) as dataset,
    cast(is_configured as boolean) as is_configured,
    cast(latest_ts as timestamptz) as latest_ts,
    cast(latest_ingested_at as timestamptz) as latest_ingested_at,
    cast(case when lag_hours < 0 then 0 else lag_hours end as integer) as lag_hours,
    cast(
        case
            when not is_configured then 'NOT_CONFIGURED'
            when latest_ts is null or lag_hours > stale_hours then 'STALE'
            when lag_hours > warn_hours then 'WARN'
            else 'FRESH'
        end as varchar
    ) as freshness_status,
    cast({{ reference_utc() }} as timestamptz) as evaluated_at_utc
from combined
