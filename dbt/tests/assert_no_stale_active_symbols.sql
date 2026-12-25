{{ config(enabled=target.name != 'smoke', severity='warn', store_failures=true) }}

-- Chỉ cần 1/50 mã được cấu hình bị STALE (ví dụ ARB đứng 7 tiếng) là trả về dòng vi phạm ngay
select symbol, sector, dataset, latest_ts, lag_hours, freshness_status, evaluated_at_utc
from {{ ref('ops_symbol_freshness') }}
where is_configured = true
  and freshness_status = 'STALE'