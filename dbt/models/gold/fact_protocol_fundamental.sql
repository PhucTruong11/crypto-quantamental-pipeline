-- [Block 1] Cấu hình incremental delete+insert cho bảng cơ bản giao thức DeFi (TVL, Fees, Revenue)
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'snapshot_dt'],
    on_schema_change='fail',
    tags=['gold', 'daily']
) }}

-- [Block 2] Đọc từ stg_protocol_fundamental kèm Receipt Guard theo khóa (symbol, snapshot_dt)
with src as (
    select s.*
    from {{ ref('stg_protocol_fundamental') }} s
    {% if is_incremental() %}
    left join {{ this }} t on s.symbol = t.symbol and s.snapshot_dt = t.snapshot_dt
    where t.symbol is null or s._ingested_at > t._ingested_at
    {% endif %}
),

-- [Block 3] Đếm độ phủ 7 chỉ số để phân tầng fundamental_tier minh bạch (không bịa 0)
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

-- [Block 4] Tính hiệu suất vốn (Fee/TVL, Rev/TVL, Rev/Fee), giữ ps_* = NULL (nguồn chưa có market_cap)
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
