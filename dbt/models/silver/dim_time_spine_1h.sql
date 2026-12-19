-- [Block 1] Cấu hình bảng trục thời gian 1h liên tục (dùng phát hiện nến thiếu ở Gold)
{{ config(materialized='table', tags=['silver', 'hourly']) }}

-- [Block 2] Tìm mốc min/max thời gian có thực trong stg_ohlcv_1h
with bounds as (
    select min(bar_ts) as min_bar_ts, max(bar_ts) as max_bar_ts
    from {{ ref('stg_ohlcv_1h') }}
),

-- [Block 3] Sinh chuỗi thời gian liên tục từng giờ UTC (không bỏ trống giờ nào)
spine as (
    select unnest(generate_series(min_bar_ts, max_bar_ts, interval '1 hour')) as bar_ts
    from bounds
    where min_bar_ts is not null and max_bar_ts is not null
)

-- [Block 4] Gắn ngày UTC và phiên giao dịch (Asia / Europe / US)
select
    cast(bar_ts as timestamptz) as bar_ts,
    {{ utc_date('bar_ts') }} as bar_date,
    {{ utc_session_bucket('bar_ts') }} as session_bucket
from spine
order by bar_ts
