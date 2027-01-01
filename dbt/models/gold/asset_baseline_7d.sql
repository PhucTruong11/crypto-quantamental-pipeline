-- [Block 1] Cấu hình bảng baseline 7 ngày (cập nhật mỗi giờ, cấp ngưỡng cho nhánh Radar 5m Phase 2)
{{ config(materialized='table', tags=['gold', 'hourly']) }}

-- [Block 2] Cố định cửa sổ 168 giờ đã đóng gần nhất theo mốc reference_utc() để đảm bảo replay tái lập
with scoped_flow as (
    select *
    from {{ ref('feature_orderflow_1h') }}
    where bar_ts + interval '1 hour' <= {{ reference_utc() }}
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

-- [Block 3] Tổng hợp ngưỡng nền 1H chính xác và ước tính 5M hiển thị (/12, không dùng làm feature ML) có ORDER BY chống trôi 1e-16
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
