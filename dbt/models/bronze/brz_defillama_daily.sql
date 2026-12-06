{{ config(materialized='view', tags=['bronze']) }}

select
    symbol,
    snapshot_dt,
    sector,
    tvl_usd,
    fees_24h_usd,
    fees_7d_usd,
    fees_30d_usd,
    revenue_24h_usd,
    revenue_7d_usd,
    revenue_30d_usd,
    tvl_source_kind,
    metrics_json,
    source_metadata_json,
    _ingested_at,
    _run_id,
    _body_sha256,
    _raw_file,
    cast(dt as date) as dt
from {{ read_lake_parquet('defillama_daily') }}