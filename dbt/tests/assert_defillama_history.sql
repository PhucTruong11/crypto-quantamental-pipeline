-- Mỗi mã trong seed có 90 ngày UTC. NULL khác 0, ngày thiếu không được bù bằng tổng một phần.
{% set end = var('defillama_history_end', none) %}
{{ config(enabled=target.name != 'smoke' and end is not none) }}
{% if end is not none %}
with expected as (
    select symbol, date '{{ modules.datetime.datetime.strptime(end, '%Y-%m-%d').date().isoformat() }}' - i::integer as metric_date
    from {{ ref('dim_asset_universe') }}
    cross join range(1, 91) d(i)
    where is_active
),
actual as (
    select *, count(*) over (partition by symbol, metric_date) as n
    from {{ ref('fact_defillama_history') }}
)
select e.symbol, e.metric_date, a.symbol as observed
from expected e full join actual a using (symbol, metric_date)
where e.symbol is null or a.symbol is null or a.n <> 1
   or (select max(bar_date) from {{ ref('fact_price_daily') }})
      is distinct from date '{{ end }}' - 1
   or a.tvl_usd < 0 or a.fees_usd < 0
   or (a._ingested_at is not null and a._ingested_at::date <= a.metric_date)
   {% for k in ['tvl', 'fees', 'revenue'] %}
   or a.{{ k }}_status is null
   or a.{{ k }}_status not in ('ok','missing','unavailable','empty','unmapped')
   or (a.{{ k }}_status = 'ok') <> (a.{{ k }}_usd is not null)
   {% endfor %}
   {% for k in ['fees', 'revenue'] %}
   or (a.{{ k }}_usd is null and a.{{ k }}_7d_usd is not null)
   or (a.{{ k }}_7d_usd is null and a.{{ k }}_30d_usd is not null)
   {% endfor %}
{% endif %}
