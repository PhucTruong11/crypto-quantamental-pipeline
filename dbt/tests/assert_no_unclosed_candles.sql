-- [Block 1] Bật test cho môi trường thường, tắt ở target smoke
{{ config(enabled=target.name != 'smoke') }}

-- [Block 2] Chặn tuyệt đối nến chưa đóng (close_time không được vượt quá _ingested_at hoặc mốc UTC hiện tại)
{% for model in ['stg_ohlcv_1h', 'stg_ohlcv_1d', 'stg_okx_ohlcv_1d'] %}
select '{{ model }}' as dataset, symbol, bar_ts, close_time, _ingested_at
from {{ ref(model) }}
where close_time > _ingested_at or close_time > {{ reference_utc() }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
