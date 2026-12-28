-- Public read-only Serving views pinned to state.serving_active_release.
-- Views execute as crypto_quant_owner so crypto_quant_reader sees only active releases
-- and remains denied direct access to schema state.

CREATE OR REPLACE VIEW serving.serving_releases AS
SELECT
    r.release_id,
    r.scope,
    r.as_of_utc,
    r.status,
    (a.release_id IS NOT NULL) AS is_current,
    r.published_at,
    r.published_seq,
    r.checksum_sha256,
    r.source_hourly_release_id,
    r.row_counts,
    r.error_message,
    r.created_at
FROM state.serving_releases r
LEFT JOIN state.serving_active_release a
    ON a.scope = r.scope AND a.release_id = r.release_id;

-- Hourly views
CREATE OR REPLACE VIEW serving.fact_price_1h AS
SELECT
    t.symbol,
    t.sector,
    t.bar_ts,
    t.close_time,
    t.bar_date,
    t.open,
    t.high,
    t.low,
    t.close,
    t.volume,
    t.quote_asset_volume,
    t.number_of_trades,
    t.prev_close_1h,
    t.pct_return_1h,
    t._ingested_at
FROM state.serving_fact_price_1h t
JOIN state.serving_active_release a
    ON a.scope = 'hourly' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.feature_orderflow_1h AS
SELECT
    t.symbol,
    t.sector,
    t.bar_ts,
    t.bar_date,
    t.session_bucket,
    t.is_missing,
    t.quote_asset_volume,
    t.number_of_trades,
    t.pct_return_1h,
    t.taker_buy_ratio,
    t.taker_sell_quote_vol,
    t.net_taker_flow_usd,
    t.avg_trade_size_usd,
    t.vol_zscore_24h,
    t._ingested_at
FROM state.serving_feature_orderflow_1h t
JOIN state.serving_active_release a
    ON a.scope = 'hourly' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.asset_baseline_7d AS
SELECT
    t.symbol,
    t.sector,
    t.as_of_bar_ts,
    t.bars_available_7d,
    t.baseline_status,
    t.avg_vol_5m_usd,
    t.std_vol_5m_usd,
    t.avg_taker_buy_7d,
    t.std_taker_buy_7d,
    t.hourly_ret_std_7d,
    t.avg_trade_size_7d
FROM state.serving_asset_baseline_7d t
JOIN state.serving_active_release a
    ON a.scope = 'hourly' AND a.release_id = t.release_id;

-- Daily views
CREATE OR REPLACE VIEW serving.fact_price_daily AS
SELECT
    t.symbol,
    t.sector,
    t.bar_date,
    t.bar_ts,
    t.close_time,
    t.open,
    t.high,
    t.low,
    t.close,
    t.volume,
    t.quote_asset_volume,
    t.number_of_trades,
    t.taker_buy_ratio,
    t.pct_return_1d,
    t.okx_close,
    t.okx_close_diff_pct,
    t.has_okx_reconciliation,
    t._ingested_at
FROM state.serving_fact_price_daily t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.feature_technical_daily AS
SELECT
    t.symbol,
    t.sector,
    t.bar_date,
    t.close,
    t.ret_1d,
    t.ret_7d,
    t.ret_30d,
    t.ma_7,
    t.ma_30,
    t.dist_from_ma30_pct,
    t.vol_30d_ann,
    t.quote_vol_30d_avg,
    t.drawdown_90d,
    t.bars_history_count
FROM state.serving_feature_technical_daily t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.fact_protocol_fundamental AS
SELECT
    t.symbol,
    t.snapshot_dt,
    t.sector,
    t.tvl_usd,
    t.tvl_status,
    t.fees_24h_usd,
    t.fees_24h_status,
    t.fees_7d_usd,
    t.fees_7d_status,
    t.fees_30d_usd,
    t.fees_30d_status,
    t.revenue_24h_usd,
    t.revenue_24h_status,
    t.revenue_7d_usd,
    t.revenue_7d_status,
    t.revenue_30d_usd,
    t.revenue_30d_status,
    t.fee_tvl_ann,
    t.rev_tvl_ann,
    t.rev_to_fee_ratio,
    t.ps_fees_ann,
    t.ps_rev_ann,
    t.fundamental_coverage_ratio,
    t.fundamental_tier,
    t._ingested_at
FROM state.serving_fact_protocol_fundamental t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.fact_sector_correlation AS
SELECT
    t.symbol,
    t.sector,
    t.as_of_dt,
    t.pair_days_30d,
    t.corr_vs_btc_30d,
    t.beta_vs_btc_30d,
    t.ret_30d,
    t.btc_ret_30d,
    t.residual_return_30d
FROM state.serving_fact_sector_correlation t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.fact_sector_corr_matrix AS
SELECT
    t.sector_a,
    t.sector_b,
    t.as_of_dt,
    t.pair_days_30d,
    t.sector_corr_30d
FROM state.serving_fact_sector_corr_matrix t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.screener_score AS
SELECT
    t.symbol,
    t.sector,
    t.is_active,
    t.as_of_dt,
    t.close,
    t.ret_7d,
    t.ret_30d,
    t.vol_30d_ann,
    t.quote_vol_30d_avg,
    t.avg_taker_buy_7d,
    t.beta_vs_btc_30d,
    t.residual_return_30d,
    t.fundamental_snapshot_dt,
    t.fundamental_age_days,
    t.fundamental_freshness,
    t.tvl_usd,
    t.fees_30d_usd,
    t.revenue_30d_usd,
    t.fee_tvl_ann,
    t.fundamental_tier,
    t.rank_momentum,
    t.rank_taker_flow,
    t.rank_liquidity,
    t.rank_low_vol,
    t.rank_fees,
    t.rank_fee_tvl,
    t.factors_available,
    t.data_completeness,
    t.composite_score_weighted,
    t.strict_fundamental_score,
    t.ranking_status,
    t.sector_rank
FROM state.serving_screener_score t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.insight_sector AS
SELECT
    t.sector,
    t.as_of_dt,
    t.asset_count,
    t.ranked_count,
    t.partial_count,
    t.not_rankable_count,
    t.tvl_reporting_assets,
    t.fees_reporting_assets,
    t.total_tvl_usd,
    t.total_fees_30d_usd,
    t.total_revenue_30d_usd,
    t.sector_fee_tvl_ann,
    t.avg_ret_7d,
    t.avg_ret_30d,
    t.avg_residual_return_30d,
    t.avg_beta_vs_btc_30d,
    t.avg_taker_buy_7d,
    t.asia_avg_taker_buy_7d,
    t.europe_avg_taker_buy_7d,
    t.us_avg_taker_buy_7d,
    t.asia_quote_vol_share_7d,
    t.europe_quote_vol_share_7d,
    t.us_quote_vol_share_7d
FROM state.serving_insight_sector t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

CREATE OR REPLACE VIEW serving.feature_orderflow_daily AS
SELECT
    t.symbol,
    t.bar_date,
    t.hours,
    t.net_by_hour,
    t.net,
    t.volume,
    t.trades
FROM state.serving_feature_orderflow_daily t
JOIN state.serving_active_release a
    ON a.scope = 'daily' AND a.release_id = t.release_id;

-- History view (decoupled from daily pointer so DefiLlama history API lag never blocks daily Serving)
CREATE OR REPLACE VIEW serving.fact_defillama_history AS
SELECT
    t.symbol,
    t.metric_date,
    t.chain_name,
    t.tvl_slug,
    t.fees_slug,
    t._ingested_at,
    t.tvl_usd,
    t.tvl_status,
    t.fees_usd,
    t.fees_status,
    t.revenue_usd,
    t.revenue_status,
    t.fees_7d_usd,
    t.fees_30d_usd,
    t.revenue_7d_usd,
    t.revenue_30d_usd
FROM state.serving_fact_defillama_history t
JOIN state.serving_active_release a
    ON a.scope = 'history' AND a.release_id = t.release_id;

-- Ops views
CREATE OR REPLACE VIEW serving.pipeline_health AS
SELECT
    t.dataset,
    t.symbol,
    t.sector,
    t.is_configured,
    t.watermark_utc,
    t.latest_bar_utc,
    t.latest_ingested_at,
    t.lag_hours,
    t.freshness_status,
    t.run_status,
    t.evaluated_at_utc,
    r.published_at
FROM state.serving_pipeline_health t
JOIN state.serving_active_release a
    ON a.scope = 'ops' AND a.release_id = t.release_id
JOIN state.serving_releases r
    ON r.release_id = a.release_id;

CREATE OR REPLACE VIEW serving.ops_quality_summary AS
SELECT
    t.as_of_dt,
    t.evaluated_at_utc,
    t.total_assets,
    t.ranked_assets,
    t.partial_assets,
    t.stale_fundamental_assets,
    t.fresh_series,
    t.warn_series,
    t.stale_series,
    t.not_configured_series,
    t.okx_outliers_total,
    t.pipeline_status,
    r.published_at
FROM state.serving_ops_quality_summary t
JOIN state.serving_active_release a
    ON a.scope = 'ops' AND a.release_id = t.release_id
JOIN state.serving_releases r
    ON r.release_id = a.release_id;

-- Least-privilege grants: SELECT only for crypto_quant_reader on schema serving.
REVOKE ALL ON ALL TABLES IN SCHEMA serving FROM PUBLIC;
GRANT USAGE ON SCHEMA serving TO crypto_quant_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO crypto_quant_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE crypto_quant_owner IN SCHEMA serving
    GRANT SELECT ON TABLES TO crypto_quant_reader;
