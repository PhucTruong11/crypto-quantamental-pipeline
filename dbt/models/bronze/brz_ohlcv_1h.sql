-- [Block 1] Cấu hình view Bronze (đọc thẳng Parquet, không sao chép dữ liệu)
{{ config(materialized='view', tags=['bronze']) }}
{% set dataset = 'binance_ohlcv_1h' %}

-- [Block 2] Giữ nguyên toàn bộ cột OHLCV gốc, metadata provenance và phân vùng ngày dt
select
    symbol,
    venue,
    interval,
    bar_ts,
    close_time,
    open,
    high,
    low,
    close,
    volume,
    quote_asset_volume,
    taker_buy_base_vol,
    taker_buy_quote_vol,
    volume_ccy,
    number_of_trades,
    raw_fields_json,
    _ingested_at,
    _run_id,
    _body_sha256,
    _raw_file,
    cast(dt as date) as dt
-- [Block 3] Gọi macro read_lake_parquet() để đọc phân vùng dt=*/part-0.parquet
from {{ read_lake_parquet(dataset) }}
