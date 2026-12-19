-- [Block 1] Khai báo Snapshot SCD Type 2 theo dõi thay đổi metadata của 50 tài sản
{% snapshot snap_dim_asset %}
{{ config(
    target_schema='snapshots',
    unique_key='symbol',
    strategy='check',
    check_cols=[
        'binance_symbol', 'okx_inst_id', 'name', 'sector',
        'chain_name', 'tvl_slug', 'fees_slug', 'fallback_exchange', 'is_active'
    ],
    invalidate_hard_deletes=True
) }}

-- [Block 2] Đọc danh mục gốc từ seed dim_asset_universe
select
    symbol, binance_symbol, okx_inst_id, name, sector,
    chain_name, tvl_slug, fees_slug, fallback_exchange, is_active
from {{ ref('dim_asset_universe') }}

{% endsnapshot %}
