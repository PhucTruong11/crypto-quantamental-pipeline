{% for model in ['brz_ohlcv_1h', 'brz_ohlcv_1d', 'brz_okx_ohlcv_1d'] %}
select '{{ model }}' as dataset, symbol, dt
from {{ ref(model) }}
where dt is null
   or dt <> cast(bar_ts at time zone 'UTC' as date)
union all
{% endfor %}
select 'brz_defillama_daily' as dataset, symbol, dt
from {{ ref('brz_defillama_daily') }}
where dt is null or dt <> snapshot_dt
