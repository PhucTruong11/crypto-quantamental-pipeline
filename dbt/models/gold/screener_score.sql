-- [Block 1] Cấu hình bảng OBT Screener xếp hạng đa nhân tố trong cùng ngành (grain symbol + as_of_dt)
{{ config(materialized='table', tags=['gold', 'daily']) }}

-- [Block 2] Lấy snapshot kỹ thuật mới nhất và fundamental mới nhất KHÔNG vượt quá as_of_dt (chống look-ahead)
with scoped_tech as (
    select * from {{ ref('feature_technical_daily') }}
    where bar_date < {{ utc_date(reference_utc()) }}
),
anchor as (select max(bar_date) as as_of_dt from scoped_tech),
latest_tech as (
    select
        t.symbol, t.sector, t.bar_date as as_of_dt,
        t.close, t.ret_7d, t.ret_30d, t.vol_30d_ann,
        t.quote_vol_30d_avg, t.drawdown_90d, t.bars_history_count
    from scoped_tech t cross join anchor a
    where t.bar_date = a.as_of_dt
),
flow_7d as (
    -- Chốt theo ngày của screener. Baseline Radar có thể đã sang ngày tiếp theo.
    select f.symbol, avg(f.taker_buy_ratio order by f.bar_ts) as avg_taker_buy_7d
    from {{ ref('feature_orderflow_1h') }} f cross join anchor a
    where not f.is_missing and {{ utc_date('f.bar_ts') }} between a.as_of_dt - 6 and a.as_of_dt
    group by f.symbol
),
latest_fundamental as (
    select
        f.symbol, f.snapshot_dt as fundamental_snapshot_dt,
        case when f.fundamental_tier = 'NON_DEFI_OR_UNMAPPED' then 'NOT_APPLICABLE'
             when a.as_of_dt - f.snapshot_dt > {{ var('fundamental_max_age_days', 1) | int }} then 'STALE'
             else 'FRESH' end as fundamental_freshness,
        f.tvl_usd, f.fees_30d_usd, f.revenue_30d_usd, f.fee_tvl_ann, f.fundamental_tier
    from {{ ref('fact_protocol_fundamental') }} f cross join anchor a
    where f.snapshot_dt <= a.as_of_dt and f._ingested_at <= {{ reference_utc() }}
      and {{ utc_date('f._ingested_at') }} <= a.as_of_dt
    qualify row_number() over (partition by f.symbol order by f.snapshot_dt desc) = 1
),
base as (
    select
        t.symbol,
        coalesce(da.sector, t.sector) as sector,
        coalesce(da.is_active, false) as is_active,
        t.as_of_dt, t.close, t.ret_7d, t.ret_30d, t.vol_30d_ann, t.quote_vol_30d_avg,
        b.avg_taker_buy_7d, c.beta_vs_btc_30d, c.residual_return_30d,
        f.fundamental_snapshot_dt,
        case when f.fundamental_snapshot_dt is not null
            then cast(datediff('day', f.fundamental_snapshot_dt, t.as_of_dt) as integer)
            else null end as fundamental_age_days,
        coalesce(f.fundamental_freshness, 'MISSING') as fundamental_freshness,
        case when f.fundamental_freshness = 'FRESH' then f.tvl_usd end as tvl_usd,
        case when f.fundamental_freshness = 'FRESH' then f.fees_30d_usd end as fees_30d_usd,
        case when f.fundamental_freshness = 'FRESH' then f.revenue_30d_usd end as revenue_30d_usd,
        case when f.fundamental_freshness = 'FRESH' then f.fee_tvl_ann end as fee_tvl_ann,
        coalesce(f.fundamental_tier, 'UNAVAILABLE') as fundamental_tier
    from latest_tech t
    left join {{ ref('dim_asset') }} da on t.symbol = da.symbol and da.is_current = true
    left join flow_7d b on t.symbol = b.symbol
    left join {{ ref('fact_sector_correlation') }} c on t.symbol = c.symbol and t.as_of_dt = c.as_of_dt
    left join latest_fundamental f on t.symbol = f.symbol
),

-- [Block 3] Tính phân vị 6 nhân tố trong cùng ngành (NULL giữ nguyên NULL, không ép thành 0)
ranked as (
    select
        *,
        case when ret_30d is null then null
             when count(ret_30d) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when ret_30d is not null then 1 else 0 end order by ret_30d asc)
        end as rank_momentum,
        case when avg_taker_buy_7d is null then null
             when count(avg_taker_buy_7d) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when avg_taker_buy_7d is not null then 1 else 0 end order by avg_taker_buy_7d asc)
        end as rank_taker_flow,
        case when quote_vol_30d_avg is null then null
             when count(quote_vol_30d_avg) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when quote_vol_30d_avg is not null then 1 else 0 end order by quote_vol_30d_avg asc)
        end as rank_liquidity,
        case when vol_30d_ann is null then null
             when count(vol_30d_ann) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when vol_30d_ann is not null then 1 else 0 end order by vol_30d_ann desc)
        end as rank_low_vol,
        case when fees_30d_usd is null then null
             when count(fees_30d_usd) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when fees_30d_usd is not null then 1 else 0 end order by fees_30d_usd asc)
        end as rank_fees,
        case when fee_tvl_ann is null then null
             when count(fee_tvl_ann) over (partition by sector) = 1 then 1.0
             else percent_rank() over (partition by sector, case when fee_tvl_ann is not null then 1 else 0 end order by fee_tvl_ann asc)
        end as rank_fee_tvl
    from base
),

-- [Block 4] Tổng hợp điểm bằng trọng số nguyên (20/20/15/15/15/15) + clamp [0,1] tránh sai số IEEE-754
scored as (
    select
        *,
        ((case when rank_momentum is not null then 1 else 0 end)
         + (case when rank_taker_flow is not null then 1 else 0 end)
         + (case when rank_liquidity is not null then 1 else 0 end)
         + (case when rank_low_vol is not null then 1 else 0 end)) as market_factors_available,
        ((case when rank_momentum is not null then 1 else 0 end)
         + (case when rank_taker_flow is not null then 1 else 0 end)
         + (case when rank_liquidity is not null then 1 else 0 end)
         + (case when rank_low_vol is not null then 1 else 0 end)
         + (case when rank_fees is not null then 1 else 0 end)
         + (case when rank_fee_tvl is not null then 1 else 0 end)) as factors_available,
        ((case when rank_momentum is not null then 20 else 0 end)
         + (case when rank_taker_flow is not null then 20 else 0 end)
         + (case when rank_liquidity is not null then 15 else 0 end)
         + (case when rank_low_vol is not null then 15 else 0 end)
         + (case when rank_fees is not null then 15 else 0 end)
         + (case when rank_fee_tvl is not null then 15 else 0 end)) as available_weight_sum,
        (coalesce(rank_momentum * 20.0, 0.0)
         + coalesce(rank_taker_flow * 20.0, 0.0)
         + coalesce(rank_liquidity * 15.0, 0.0)
         + coalesce(rank_low_vol * 15.0, 0.0)
         + coalesce(rank_fees * 15.0, 0.0)
         + coalesce(rank_fee_tvl * 15.0, 0.0)) as weighted_rank_sum
    from ranked
),
final_status as (
    select
        *,
        case when factors_available = 6 then 'RANKED'
             when market_factors_available >= 3 then 'PARTIAL'
             else 'NOT_RANKABLE' end as ranking_status,
        case when market_factors_available >= 3 and available_weight_sum > 0
             then least(1.0, greatest(0.0, weighted_rank_sum / cast(available_weight_sum as double)))
             else null end as composite_score_weighted,
        case when factors_available = 6
             then least(1.0, greatest(0.0, weighted_rank_sum / 100.0))
             else null end as strict_fundamental_score
    from scored
)

-- [Block 5] Gắn thứ hạng nội ngành (sector_rank) và ép kiểu đúng contract
select
    cast(symbol as varchar) as symbol,
    cast(sector as varchar) as sector,
    cast(is_active as boolean) as is_active,
    cast(as_of_dt as date) as as_of_dt,
    cast(close as decimal(38,18)) as close,
    cast(ret_7d as double) as ret_7d,
    cast(ret_30d as double) as ret_30d,
    cast(vol_30d_ann as double) as vol_30d_ann,
    cast(quote_vol_30d_avg as double) as quote_vol_30d_avg,
    cast(avg_taker_buy_7d as double) as avg_taker_buy_7d,
    cast(beta_vs_btc_30d as double) as beta_vs_btc_30d,
    cast(residual_return_30d as double) as residual_return_30d,
    cast(fundamental_snapshot_dt as date) as fundamental_snapshot_dt,
    cast(fundamental_age_days as integer) as fundamental_age_days,
    cast(fundamental_freshness as varchar) as fundamental_freshness,
    cast(tvl_usd as decimal(38,18)) as tvl_usd,
    cast(fees_30d_usd as decimal(38,18)) as fees_30d_usd,
    cast(revenue_30d_usd as decimal(38,18)) as revenue_30d_usd,
    cast(fee_tvl_ann as double) as fee_tvl_ann,
    cast(fundamental_tier as varchar) as fundamental_tier,
    cast(rank_momentum as double) as rank_momentum,
    cast(rank_taker_flow as double) as rank_taker_flow,
    cast(rank_liquidity as double) as rank_liquidity,
    cast(rank_low_vol as double) as rank_low_vol,
    cast(rank_fees as double) as rank_fees,
    cast(rank_fee_tvl as double) as rank_fee_tvl,
    cast(factors_available as integer) as factors_available,
    cast(factors_available / 6.0 as double) as data_completeness,
    cast(composite_score_weighted as double) as composite_score_weighted,
    cast(strict_fundamental_score as double) as strict_fundamental_score,
    cast(ranking_status as varchar) as ranking_status,
    cast(
        case when ranking_status in ('RANKED', 'PARTIAL') and composite_score_weighted is not null
             then dense_rank() over (
                 partition by sector, case when ranking_status in ('RANKED', 'PARTIAL') then 1 else 0 end
                 order by composite_score_weighted desc
             )
             else null end as integer
    ) as sector_rank
from final_status
