-- [Block 1] Bật test cho môi trường thường, tắt ở target smoke
{{ config(enabled=target.name != 'smoke') }}

-- [Block 2] Kiểm tra miền giá trị OHLCV, ngày UTC và tỷ lệ orderflow trên cả 3 bảng nến Silver (0 dòng = PASS)
{% for model, venue, interval in [
    ('stg_ohlcv_1h', 'binance', '1h'),
    ('stg_ohlcv_1d', 'binance', '1d'),
    ('stg_okx_ohlcv_1d', 'okx', '1d')
] %}
select '{{ model }}' as dataset, symbol, bar_ts
from {{ ref(model) }}
where venue <> '{{ venue }}'
   or interval <> '{{ interval }}'
   or bar_date <> dt
   or bar_date <> {{ utc_date('bar_ts') }}
   or close_time <= bar_ts
   or close_time > _ingested_at
   or open <= 0 or low <= 0
   or high < greatest(open, close)
   or low > least(open, close)
   or volume < 0 or quote_asset_volume < 0
   or taker_buy_ratio < 0 or taker_buy_ratio > 1
   or (taker_buy_base_vol is not null and (taker_buy_base_vol < 0 or taker_buy_base_vol > volume))
   or (taker_buy_quote_vol is not null and (taker_buy_quote_vol < 0 or taker_buy_quote_vol > quote_asset_volume))
{% if not loop.last %}union all{% endif %}
{% endfor %}
