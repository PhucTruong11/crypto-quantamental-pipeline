-- [Block 1] Cấu hình view Bronze cho nến ngày OKX 1d (nguồn đối soát chéo)
{{ config(materialized='view', tags=['bronze']) }}
{% set dataset = 'okx_ohlcv_1d' %}

-- [Block 2] Giữ nguyên cột OHLCV và giữ NULL với các trường OKX không cung cấp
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
-- [Block 3] Đọc thẳng file Parquet OKX từ lake qua macro read_lake_parquet()
from {{ read_lake_parquet(dataset) }}
