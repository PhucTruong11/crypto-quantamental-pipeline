-- One row per gap across the whole feed. Today is still open in UTC.
{{ config(enabled=target.name != 'smoke', severity='warn', store_failures=true) }}

with observed as (
    select distinct snapshot_dt
    from {{ ref('fact_protocol_fundamental') }}
    where _ingested_at <= {{ reference_utc() }} and snapshot_dt < {{ utc_date(reference_utc()) }}
),
ranges as (
    select snapshot_dt + 1 as missing_from,
           lead(snapshot_dt, 1, {{ utc_date(reference_utc()) }}) over (order by snapshot_dt) as missing_until
    from observed
)
select missing_from, missing_until - 1 as missing_through, missing_until - missing_from as missing_days
from ranges
where missing_until > missing_from
