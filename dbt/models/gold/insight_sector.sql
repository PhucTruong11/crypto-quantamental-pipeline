-- [Block 1] Cấu hình bảng tổng hợp ngành cho Tab 1 Dashboard (grain sector + as_of_dt)
{{ config(materialized='table', tags=['gold', 'daily']) }}

-- [Block 2] Tổng hợp dòng tiền và tỷ trọng thanh khoản 7 ngày theo 3 phiên Á–Âu–Mỹ (ORDER BY bar_ts, symbol)
with screener as (select * from {{ ref('screener_score') }}),
flow_7d as (
    select f.symbol, f.bar_ts, f.sector, f.session_bucket, f.taker_buy_ratio,
           cast(f.quote_asset_volume as double) as quote_vol_usd
    from {{ ref('feature_orderflow_1h') }} f
    inner join screener s on s.symbol = f.symbol
    where not f.is_missing and {{ utc_date('f.bar_ts') }} between s.as_of_dt - 6 and s.as_of_dt
),
session_agg as (
    select
        sector,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'Asia') as asia_avg_taker_buy_7d,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'Europe') as europe_avg_taker_buy_7d,
        avg(taker_buy_ratio order by bar_ts, symbol) filter (where session_bucket = 'US') as us_avg_taker_buy_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'Asia')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as asia_quote_vol_share_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'Europe')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as europe_quote_vol_share_7d,
        {{ safe_ratio("sum(quote_vol_usd order by bar_ts, symbol) filter (where session_bucket = 'US')", "sum(quote_vol_usd order by bar_ts, symbol)") }} as us_quote_vol_share_7d
    from flow_7d
    group by sector
),

-- [Block 3] Tổng hợp TVL, Fees, Revenue, Return, Beta & Alpha trung bình theo từng ngành
sector_agg as (
    select
        sector, max(as_of_dt) as as_of_dt,
        count(*) as asset_count,
        count(*) filter (where ranking_status = 'RANKED') as ranked_count,
        count(*) filter (where ranking_status = 'PARTIAL') as partial_count,
        count(*) filter (where ranking_status = 'NOT_RANKABLE') as not_rankable_count,
        count(tvl_usd) as tvl_reporting_assets,
        count(fees_30d_usd) as fees_reporting_assets,
        sum(tvl_usd) as total_tvl_usd,
        sum(fees_30d_usd) as total_fees_30d_usd,
        sum(revenue_30d_usd) as total_revenue_30d_usd,
        avg(ret_7d order by symbol) as avg_ret_7d,
        avg(ret_30d order by symbol) as avg_ret_30d,
        avg(residual_return_30d order by symbol) as avg_residual_return_30d,
        avg(beta_vs_btc_30d order by symbol) as avg_beta_vs_btc_30d,
        avg(avg_taker_buy_7d order by symbol) as avg_taker_buy_7d
    from screener
    group by sector
)

-- [Block 4] Ghép chỉ số ngành với dòng tiền 3 phiên và ép kiểu đúng contract
select
    cast(s.sector as varchar) as sector,
    cast(s.as_of_dt as date) as as_of_dt,
    cast(s.asset_count as integer) as asset_count,
    cast(s.ranked_count as integer) as ranked_count,
    cast(s.partial_count as integer) as partial_count,
    cast(s.not_rankable_count as integer) as not_rankable_count,
    cast(s.tvl_reporting_assets as integer) as tvl_reporting_assets,
    cast(s.fees_reporting_assets as integer) as fees_reporting_assets,
    cast(s.total_tvl_usd as decimal(38,18)) as total_tvl_usd,
    cast(s.total_fees_30d_usd as decimal(38,18)) as total_fees_30d_usd,
    cast(s.total_revenue_30d_usd as decimal(38,18)) as total_revenue_30d_usd,
    cast({{ safe_ratio('s.total_fees_30d_usd * 12.0', 's.total_tvl_usd') }} as double) as sector_fee_tvl_ann,
    cast(s.avg_ret_7d as double) as avg_ret_7d,
    cast(s.avg_ret_30d as double) as avg_ret_30d,
    cast(s.avg_residual_return_30d as double) as avg_residual_return_30d,
    cast(s.avg_beta_vs_btc_30d as double) as avg_beta_vs_btc_30d,
    cast(s.avg_taker_buy_7d as double) as avg_taker_buy_7d,
    cast(sa.asia_avg_taker_buy_7d as double) as asia_avg_taker_buy_7d,
    cast(sa.europe_avg_taker_buy_7d as double) as europe_avg_taker_buy_7d,
    cast(sa.us_avg_taker_buy_7d as double) as us_avg_taker_buy_7d,
    cast(sa.asia_quote_vol_share_7d as double) as asia_quote_vol_share_7d,
    cast(sa.europe_quote_vol_share_7d as double) as europe_quote_vol_share_7d,
    cast(sa.us_quote_vol_share_7d as double) as us_quote_vol_share_7d
from sector_agg s
left join session_agg sa on s.sector = sa.sector
