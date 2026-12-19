-- [Block 1] Bật test cho môi trường thường, tắt ở target smoke
{{ config(enabled=target.name != 'smoke') }}

-- [Block 2] Đối soát 2 chiều Bronze <-> Silver cho 3 bảng nến (không mất dòng, không sai lệch giá trị & provenance)
{% for bronze, silver in [
    ('brz_ohlcv_1h', 'stg_ohlcv_1h'),
    ('brz_ohlcv_1d', 'stg_ohlcv_1d'),
    ('brz_okx_ohlcv_1d', 'stg_okx_ohlcv_1d')
] %}
select '{{ silver }}' as dataset, coalesce(b.symbol, s.symbol) as symbol,
       cast(coalesce(b.bar_ts, s.bar_ts) as varchar) as record_time
from {{ ref(bronze) }} b
full outer join {{ ref(silver) }} s
    on b.symbol = s.symbol and b.venue = s.venue and b.interval = s.interval and b.bar_ts = s.bar_ts
where b.symbol is null or s.symbol is null
   or b._ingested_at is distinct from s._ingested_at
   or b._raw_file is distinct from s._raw_file
   {% for field in ['open','high','low','close','volume','quote_asset_volume','taker_buy_base_vol','taker_buy_quote_vol','volume_ccy','number_of_trades'] %}
   or b.{{ field }} is distinct from s.{{ field }}
   {% endfor %}
union all
{% endfor %}

-- [Block 3] Đối soát 2 chiều Bronze <-> Silver cho bảng DefiLlama fundamental
select 'stg_protocol_fundamental' as dataset, coalesce(b.symbol, s.symbol) as symbol,
       cast(coalesce(b.snapshot_dt, s.snapshot_dt) as varchar) as record_time
from {{ ref('brz_defillama_daily') }} b
full outer join {{ ref('stg_protocol_fundamental') }} s
    on b.symbol = s.symbol and b.snapshot_dt = s.snapshot_dt
where b.symbol is null or s.symbol is null
   or b._ingested_at is distinct from s._ingested_at
   or b._raw_file is distinct from s._raw_file
   {% for field in ['tvl_usd','fees_24h_usd','fees_7d_usd','fees_30d_usd','revenue_24h_usd','revenue_7d_usd','revenue_30d_usd'] %}
   or b.{{ field }} is distinct from s.{{ field }}
   {% endfor %}
