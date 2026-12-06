{{ config(materialized='view', tags=['bronze']) }}
{% set dataset = 'binance_ohlcv_1h' %}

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
from {{ read_lake_parquet(dataset) }}
