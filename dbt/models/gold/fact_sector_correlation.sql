-- [Block 1] Cấu hình bảng tương quan, Beta theo BTC và Residual Alpha 30 ngày (grain symbol + as_of_dt)
{{ config(materialized='table', tags=['gold', 'daily']) }}

-- [Block 2] Cố định cửa sổ 30 ngày đã đóng gần nhất trước ngày UTC của reference_utc() và tách chuỗi return BTC
with scoped_daily as (
    select * from {{ ref('fact_price_daily') }}
    where bar_date < {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_daily),
window_30d as (
    select d.symbol, d.sector, a.as_of_dt, d.bar_date, d.pct_return_1d
    from scoped_daily d cross join anchor a
    where a.as_of_dt is not null
      and d.bar_date > a.as_of_dt - interval '30 days'
      and d.bar_date <= a.as_of_dt
),
btc_30d as (
    select bar_date, pct_return_1d as btc_return_1d
    from window_30d where symbol = 'BTC'
),

-- [Block 3] Tính corr, covar, var trên cùng tập ngày đủ cặp lợi suất (ORDER BY chống trôi 1e-16 trên DuckDB)
paired as (
    select
        w.symbol,
        max(w.sector) as sector,
        max(w.as_of_dt) as as_of_dt,
        count(*) filter (where w.pct_return_1d is not null and b.btc_return_1d is not null) as pair_days_30d,
        corr(w.pct_return_1d, b.btc_return_1d order by w.bar_date)
            filter (where w.pct_return_1d is not null and b.btc_return_1d is not null) as raw_corr_vs_btc_30d,
        covar_samp(w.pct_return_1d, b.btc_return_1d order by w.bar_date)
            filter (where w.pct_return_1d is not null and b.btc_return_1d is not null) as cov_asset_btc,
        var_samp(b.btc_return_1d order by w.bar_date)
            filter (where w.pct_return_1d is not null and b.btc_return_1d is not null) as var_btc
    from window_30d w
    left join btc_30d b on w.bar_date = b.bar_date
    group by w.symbol
),
tech_as_of as (
    select t.symbol, t.ret_30d
    from {{ ref('feature_technical_daily') }} t cross join anchor a
    where t.bar_date = a.as_of_dt
),
btc_ret as (select max(ret_30d) as btc_ret_30d from tech_as_of where symbol = 'BTC'),
calc as (
    select
        p.symbol, p.sector, p.as_of_dt, p.pair_days_30d,
        case
            when p.symbol = 'BTC' and p.pair_days_30d >= 20 then 1.0
            when p.pair_days_30d >= 20 and p.var_btc > 0
                 and p.raw_corr_vs_btc_30d is not null and not isnan(p.raw_corr_vs_btc_30d)
                then least(1.0, greatest(-1.0, p.raw_corr_vs_btc_30d))
            else null
        end as corr_vs_btc_30d,
        case
            when p.symbol = 'BTC' and p.pair_days_30d >= 20 then 1.0
            when p.pair_days_30d >= 20 then {{ safe_ratio('p.cov_asset_btc', 'p.var_btc') }}
            else null
        end as beta_vs_btc_30d,
        t.ret_30d, br.btc_ret_30d
    from paired p
    left join tech_as_of t on p.symbol = t.symbol
    cross join btc_ret br
)

-- [Block 4] Tách Residual Return 30d = ret_30d - beta * btc_ret_30d và ép kiểu đúng contract
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(as_of_dt as date) as as_of_dt,
    cast(pair_days_30d as integer) as pair_days_30d,
    cast(corr_vs_btc_30d as double) as corr_vs_btc_30d,
    cast(beta_vs_btc_30d as double) as beta_vs_btc_30d,
    cast(ret_30d as double) as ret_30d,
    cast(btc_ret_30d as double) as btc_ret_30d,
    cast(
        case when ret_30d is not null and beta_vs_btc_30d is not null and btc_ret_30d is not null
            then ret_30d - (beta_vs_btc_30d * btc_ret_30d) else null end
        as double
    ) as residual_return_30d
from calc
