-- [Block 1] Cấu hình incremental delete+insert theo khóa tự nhiên (chặn đổi schema ngoài ý muốn)
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['symbol', 'venue', 'interval', 'bar_ts'],
    on_schema_change='fail',
    tags=['silver', 'hourly']
) }}

-- [Block 2] Đọc nguồn từ tầng Bronze qua ref() để tạo DAG phụ thuộc
{% set bronze_model = 'brz_ohlcv_1h' %}

with src as (
    select * from {{ ref(bronze_model) }}
)

-- [Block 3] Chuẩn hóa cột dẫn xuất (ngày UTC, tỷ lệ taker buy an toàn, cờ orderflow)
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

-- [Block 4] Receipt Guard: chỉ nạp dòng mới hoặc bản ghi có _ingested_at mới hơn
{% if is_incremental() %}
-- shortcut: scan Bronze ở quy mô local; dùng changed-partition manifest khi đo thấy chậm.
left join {{ this }} t
    on s.symbol = t.symbol
   and s.venue = t.venue
   and s.interval = t.interval
   and s.bar_ts = t.bar_ts
where t.symbol is null or s._ingested_at > t._ingested_at
{% endif %}
