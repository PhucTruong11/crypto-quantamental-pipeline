{{ config(enabled=target.name != 'smoke') }}

select
    symbol,
    snapshot_dt,
    count(*) as rows_per_key
from {{ ref('brz_defillama_daily') }}
group by symbol, snapshot_dt
having count(*) > 1
