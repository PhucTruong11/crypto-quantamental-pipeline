-- [Block 1] Cấu hình bảng ma trận tương quan giữa 5 nhóm ngành (grain sector_a + sector_b + as_of_dt)
{{ config(materialized='table', tags=['gold', 'daily']) }}

-- [Block 2] Tính lợi suất trung bình ngày của từng nhóm ngành trong 30 ngày đã đóng gần nhất (ORDER BY symbol)
with scoped_daily as (
    select * from {{ ref('fact_price_daily') }}
    where bar_date < {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_daily),
sector_daily_ret as (
    select
        d.sector, a.as_of_dt, d.bar_date,
        avg(d.pct_return_1d order by d.symbol) as sector_return_1d
    from scoped_daily d cross join anchor a
    where a.as_of_dt is not null
      and d.bar_date > a.as_of_dt - interval '30 days'
      and d.bar_date <= a.as_of_dt
      and d.pct_return_1d is not null
    group by d.sector, a.as_of_dt, d.bar_date
),

-- [Block 3] Ghép cặp từng đôi ngành (sector_a, sector_b) và tính tương quan 30d có ORDER BY bar_date
pairs as (
    select
        a.sector as sector_a,
        b.sector as sector_b,
        max(a.as_of_dt) as as_of_dt,
        count(*) as pair_days_30d,
        corr(a.sector_return_1d, b.sector_return_1d order by a.bar_date) as raw_corr_30d
    from sector_daily_ret a
    inner join sector_daily_ret b on a.bar_date = b.bar_date
    group by a.sector, b.sector
)

-- [Block 4] Chuẩn hóa đường chéo = 1.0 (khi đủ >= 20 ngày) và ép kiểu đúng contract
select
    cast(sector_a as varchar) as sector_a,
    cast(sector_b as varchar) as sector_b,
    cast(as_of_dt as date) as as_of_dt,
    cast(pair_days_30d as integer) as pair_days_30d,
    cast(
        case
            when sector_a = sector_b and pair_days_30d >= 20 then 1.0
            when pair_days_30d >= 20 then raw_corr_30d
            else null
        end as double
    ) as sector_corr_30d
from pairs
