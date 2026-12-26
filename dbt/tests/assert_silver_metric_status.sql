-- [Block 1] Bật test cho môi trường thường, tắt ở target smoke
{{ config(enabled=target.name != 'smoke') }}

-- [Block 2] Kiểm tra nhất quán giữa giá trị 7 metric DefiLlama và cột status (ok => không NULL, khác ok => phải NULL; riêng revenue_* cho phép âm theo kinh tế L2)
{% set metrics = ['tvl_usd','fees_24h_usd','fees_7d_usd','fees_30d_usd','revenue_24h_usd','revenue_7d_usd','revenue_30d_usd'] %}
{% set non_negative_metrics = ['tvl_usd','fees_24h_usd','fees_7d_usd','fees_30d_usd'] %}
{% for metric in metrics %}
{% set status = metric | replace('_usd', '') ~ '_status' %}
select symbol, snapshot_dt, '{{ metric }}' as metric
from {{ ref('stg_protocol_fundamental') }}
where {{ status }} is null
   or {{ status }} not in ('ok', 'partial', 'unavailable', 'source_unavailable', 'not_configured', 'source_error')
   or ({{ status }} = 'ok' and {{ metric }} is null)
   or ({{ status }} <> 'ok' and {{ metric }} is not null)
   {% if metric in non_negative_metrics %}or {{ metric }} < 0{% endif %}
{% if not loop.last %}union all{% endif %}
{% endfor %}
