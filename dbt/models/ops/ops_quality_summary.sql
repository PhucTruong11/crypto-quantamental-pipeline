-- [Block 1] Bảng tổng hợp 1 dòng sức khỏe toàn pipeline cho Dashboard Data Quality & Airflow Watchdog
{{ config(materialized='table', tags=['ops', 'daily']) }}

-- [Block 2] Gom chỉ số độ mới từ ops_symbol_freshness, độ phủ từ screener_score và chênh lệch sàn từ fact_price_daily
with fresh as (
    select
        count(*) filter (where is_configured and freshness_status = 'FRESH') as fresh_series,
        count(*) filter (where is_configured and freshness_status = 'WARN') as warn_series,
        count(*) filter (where is_configured and freshness_status = 'STALE') as stale_series,
        count(*) filter (where not is_configured) as not_configured_series
    from {{ ref('ops_symbol_freshness') }}
),
scr as (
    select
        max(as_of_dt) as as_of_dt,
        count(*) as total_assets,
        count(*) filter (where ranking_status = 'RANKED') as ranked_assets,
        count(*) filter (where ranking_status = 'PARTIAL') as partial_assets,
        count(*) filter (where fundamental_freshness = 'STALE') as stale_fundamental_assets
    from {{ ref('screener_score') }}
),
okx_diff as (
    select count(*) filter (where has_okx_reconciliation and okx_close_diff_pct > 0.01) as okx_outliers_total
    from {{ ref('fact_price_daily') }}
)

-- [Block 3] Xuất 1 bản ghi trạng thái HEALTHY / DEGRADED ép kiểu đúng contract
select
    cast(scr.as_of_dt as date) as as_of_dt,
    cast({{ reference_utc() }} as timestamptz) as evaluated_at_utc,
    cast(scr.total_assets as integer) as total_assets,
    cast(scr.ranked_assets as integer) as ranked_assets,
    cast(scr.partial_assets as integer) as partial_assets,
    cast(scr.stale_fundamental_assets as integer) as stale_fundamental_assets,
    cast(fresh.fresh_series as integer) as fresh_series,
    cast(fresh.warn_series as integer) as warn_series,
    cast(fresh.stale_series as integer) as stale_series,
    cast(fresh.not_configured_series as integer) as not_configured_series,
    cast(okx_diff.okx_outliers_total as integer) as okx_outliers_total,
    cast(case when fresh.stale_series = 0 then 'HEALTHY' else 'DEGRADED' end as varchar) as pipeline_status
from scr
cross join fresh
cross join okx_diff
