-- [Block 1] Cấu hình incremental delete+insert cho nến ngày OKX 1d (nguồn đối soát chéo)
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'venue', 'interval', 'bar_ts'],
    on_schema_change='fail',
    tags=['silver', 'daily']
) }}

-- [Block 2] Đọc nguồn từ Bronze OKX qua ref()
{% set bronze_model = 'brz_okx_ohlcv_1d' %}

with src as (
    select * from {{ ref(bronze_model) }}
)

-- [Block 3] Chuẩn hóa cột dẫn xuất (OKX không có taker buy nên taker_buy_ratio = NULL, has_orderflow = false)
select
    s.symbol,
    s.venue,
    s.interval,
    s.bar_ts,
    s.close_time,
    s.open,
    s.high,
    s.low,
    s.close,
    s.volume,
    s.quote_asset_volume,
    s.taker_buy_base_vol,
    s.taker_buy_quote_vol,
    s.volume_ccy,
    s.number_of_trades,
    s.raw_fields_json,
    s._ingested_at,
    s._run_id,
    s._body_sha256,
    s._raw_file,
    s.dt,
    {{ utc_date('s.bar_ts') }} as bar_date,
    cast({{ safe_ratio('s.taker_buy_quote_vol', 's.quote_asset_volume') }} as double) as taker_buy_ratio,
    s.taker_buy_quote_vol is not null as has_orderflow
from src s

-- [Block 4] Receipt Guard: chỉ nạp nến mới hoặc bản ghi nạp mới hơn
{% if is_incremental() %}
-- shortcut: scan Bronze ở quy mô local; dùng changed-partition manifest khi đo thấy chậm.
left join {{ this }} t
    on s.symbol = t.symbol
   and s.venue = t.venue
   and s.interval = t.interval
   and s.bar_ts = t.bar_ts
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
