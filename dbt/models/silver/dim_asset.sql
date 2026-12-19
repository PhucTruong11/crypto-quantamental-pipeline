-- [Block 1] Cấu hình view dimension tài sản dùng chung cho cả nhánh hourly và daily
{{ config(materialized='view', tags=['silver', 'hourly', 'daily']) }}

-- [Block 2] Đọc từ SCD2 snapshot và chuẩn hóa 3 cột hiệu lực (valid_from, valid_to, is_current)
select
    symbol, binance_symbol, okx_inst_id, name, sector,
    chain_name, tvl_slug, fees_slug, fallback_exchange, is_active,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_dim_asset') }}
