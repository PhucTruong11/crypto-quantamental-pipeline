{{ config(enabled=target.name != 'smoke') }}

{% for model in ['brz_ohlcv_1h', 'brz_ohlcv_1d', 'brz_okx_ohlcv_1d'] %}
select
    '{{ model }}' as dataset,
    symbol,
    venue,
    interval,
    bar_ts,
    count(*) as rows_per_key
from {{ ref(model) }}
group by symbol, venue, interval, bar_ts
having count(*) > 1
{% if not loop.last %}union all{% endif %}
{% endfor %}
