-- Dữ liệu hồi cứu. Không dùng thay snapshot thực thu cho screener hoặc backtest point-in-time.
{% set end = var('defillama_history_end', none) %}
{{ config(enabled=end is not none, materialized='table') }}
{% if end is not none %}
{% set cutoff = modules.datetime.datetime.strptime(end, '%Y-%m-%d').date().isoformat() %}
{% set root = var('lake_root') | replace('\\', '/') | replace("'", "''") %}

with history as (
    select *
    from read_parquet('{{ root }}/history/defillama/{{ cutoff }}/history.parquet')
    where metric_date >= date '{{ cutoff }}' - 119 and metric_date < date '{{ cutoff }}'
),
rolling as (
    select
        *
        {% for metric in ['fees', 'revenue'] %}
        {% for days in [7, 30] %}
        , case when count({{ metric }}_usd) over w{{ days }} = {{ days }}
               then sum({{ metric }}_usd) over w{{ days }}
          end as {{ metric }}_{{ days }}d_usd
        {% endfor %}
        {% endfor %}
    from history
    window
        w7 as (partition by symbol order by metric_date range between interval 6 day preceding and current row),
        w30 as (partition by symbol order by metric_date range between interval 29 day preceding and current row)
)
select *
from rolling
where metric_date >= date '{{ cutoff }}' - 90
{% endif %}
