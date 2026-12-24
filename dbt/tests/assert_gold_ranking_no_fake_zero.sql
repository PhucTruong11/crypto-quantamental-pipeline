-- [Block 1] Bật test mức error cho môi trường thường, tắt ở target smoke
{{ config(enabled=target.name != 'smoke') }}

-- [Block 2] Chặn tuyệt đối tình trạng điền 0 giả hoặc gắn nhầm RANKED khi thiếu fundamental (0 dòng = PASS)
select symbol, sector, as_of_dt, ranking_status, factors_available, fees_30d_usd, fee_tvl_ann
from {{ ref('screener_score') }}
where (ranking_status = 'RANKED' and (fees_30d_usd is null or fee_tvl_ann is null or factors_available < 6))
   or (fundamental_tier = 'NON_DEFI_OR_UNMAPPED' and (tvl_usd is not null or fees_30d_usd is not null or fee_tvl_ann is not null))
   or (sector = 'Pay/Meme' and ranking_status = 'RANKED')
   or fundamental_snapshot_dt > as_of_dt
   or (fundamental_freshness <> 'FRESH' and (
       tvl_usd is not null or fees_30d_usd is not null or revenue_30d_usd is not null
       or fee_tvl_ann is not null or rank_fees is not null or rank_fee_tvl is not null
       or strict_fundamental_score is not null or ranking_status = 'RANKED'))
