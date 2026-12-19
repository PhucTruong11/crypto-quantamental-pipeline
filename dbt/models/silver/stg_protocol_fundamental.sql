-- [Block 1] Cấu hình incremental delete+insert theo khóa (symbol, snapshot_dt)
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'snapshot_dt'],
    on_schema_change='fail',
    tags=['silver', 'daily']
) }}

-- [Block 2] Danh sách 7 metric DefiLlama để vòng lặp Jinja tự sinh cột trạng thái
{% set metrics = [
    'tvl_usd',
    'fees_24h_usd', 'fees_7d_usd', 'fees_30d_usd',
    'revenue_24h_usd', 'revenue_7d_usd', 'revenue_30d_usd'
] %}

with src as (
    select * from {{ ref('brz_defillama_daily') }}
)

-- [Block 3] Giữ nguyên giá trị NULL hợp lệ và tách trạng thái từng metric từ metrics_json
select
    s.symbol,
    s.snapshot_dt,
    s.sector,
    {% for metric in metrics %}
    s.{{ metric }},
    (s.metrics_json::json ->> '$.{{ metric }}.status') as {{ metric | replace('_usd', '') }}_status,
    {% endfor %}
    s.tvl_source_kind,
    s.metrics_json,
    s.source_metadata_json,
    s._ingested_at,
    s._run_id,
    s._body_sha256,
    s._raw_file,
    s.dt
from src s

-- [Block 4] Receipt Guard: chỉ nạp snapshot mới hoặc bản ghi nạp mới hơn
{% if is_incremental() %}
left join {{ this }} t
    on s.symbol = t.symbol
   and s.snapshot_dt = t.snapshot_dt
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
