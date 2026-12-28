-- PostgreSQL Serving WAP backing tables and release pointers (private to schema state).
-- Only crypto_quant_owner can access schema state; readers consume views in schema serving.

CREATE SEQUENCE IF NOT EXISTS state.serving_publish_seq;

CREATE TABLE IF NOT EXISTS state.serving_releases (
    release_id text PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    as_of_utc timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('STAGED', 'PUBLISHED', 'FAILED', 'ROLLED_BACK')),
    checksum_sha256 text NOT NULL,
    source_hourly_release_id text REFERENCES state.serving_releases(release_id) ON DELETE SET NULL,
    duckdb_path text NOT NULL DEFAULT '',
    row_counts jsonb NOT NULL DEFAULT '{}'::jsonb,
    audit_report jsonb NOT NULL DEFAULT '{}'::jsonb,
    error_message text,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    published_seq bigint
);

CREATE INDEX IF NOT EXISTS idx_serving_releases_scope_seq
    ON state.serving_releases (scope, status, published_seq DESC);

CREATE INDEX IF NOT EXISTS idx_serving_releases_scope_as_of
    ON state.serving_releases (scope, as_of_utc DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS state.serving_active_release (
    scope text PRIMARY KEY CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    release_id text NOT NULL REFERENCES state.serving_releases(release_id),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS state.serving_release_events (
    event_id bigserial PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    action text NOT NULL CHECK (action IN ('PUBLISH', 'ROLLBACK')),
    from_release_id text REFERENCES state.serving_releases(release_id) ON DELETE SET NULL,
    to_release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    reason text,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

-- =============================================================================
-- Hourly scope backing tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS state.serving_fact_price_1h (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    bar_ts timestamptz NOT NULL,
    close_time timestamptz NOT NULL,
    bar_date date NOT NULL,
    open numeric(38,18) NOT NULL,
    high numeric(38,18) NOT NULL,
    low numeric(38,18) NOT NULL,
    close numeric(38,18) NOT NULL,
    volume numeric(38,18) NOT NULL,
    quote_asset_volume numeric(38,18) NOT NULL,
    number_of_trades bigint,
    prev_close_1h numeric(38,18),
    pct_return_1h double precision,
    _ingested_at timestamptz NOT NULL,
    PRIMARY KEY (release_id, symbol, bar_ts)
);

CREATE TABLE IF NOT EXISTS state.serving_feature_orderflow_1h (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    bar_ts timestamptz NOT NULL,
    bar_date date NOT NULL,
    session_bucket text NOT NULL,
    is_missing boolean NOT NULL,
    quote_asset_volume numeric(38,18),
    number_of_trades bigint,
    pct_return_1h double precision,
    taker_buy_ratio double precision,
    taker_sell_quote_vol numeric(38,18),
    net_taker_flow_usd numeric(38,18),
    avg_trade_size_usd double precision,
    vol_zscore_24h double precision,
    _ingested_at timestamptz,
    PRIMARY KEY (release_id, symbol, bar_ts)
);

CREATE INDEX IF NOT EXISTS idx_serving_orderflow_1h_ts
    ON state.serving_feature_orderflow_1h (release_id, bar_ts DESC, symbol);

CREATE TABLE IF NOT EXISTS state.serving_asset_baseline_7d (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    as_of_bar_ts timestamptz NOT NULL,
    bars_available_7d integer NOT NULL,
    baseline_status text NOT NULL,
    avg_vol_5m_usd double precision,
    std_vol_5m_usd double precision,
    avg_taker_buy_7d double precision,
    std_taker_buy_7d double precision,
    hourly_ret_std_7d double precision,
    avg_trade_size_7d double precision,
    PRIMARY KEY (release_id, symbol)
);

-- =============================================================================
-- Daily scope backing tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS state.serving_fact_price_daily (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    bar_date date NOT NULL,
    bar_ts timestamptz NOT NULL,
    close_time timestamptz NOT NULL,
    open numeric(38,18) NOT NULL,
    high numeric(38,18) NOT NULL,
    low numeric(38,18) NOT NULL,
    close numeric(38,18) NOT NULL,
    volume numeric(38,18) NOT NULL,
    quote_asset_volume numeric(38,18) NOT NULL,
    number_of_trades bigint,
    taker_buy_ratio double precision,
    pct_return_1d double precision,
    okx_close numeric(38,18),
    okx_close_diff_pct double precision,
    has_okx_reconciliation boolean NOT NULL,
    _ingested_at timestamptz NOT NULL,
    PRIMARY KEY (release_id, symbol, bar_date)
);

CREATE INDEX IF NOT EXISTS idx_serving_price_daily_date
    ON state.serving_fact_price_daily (release_id, bar_date DESC, symbol);

CREATE TABLE IF NOT EXISTS state.serving_feature_technical_daily (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    bar_date date NOT NULL,
    close numeric(38,18) NOT NULL,
    ret_1d double precision,
    ret_7d double precision,
    ret_30d double precision,
    ma_7 double precision,
    ma_30 double precision,
    dist_from_ma30_pct double precision,
    vol_30d_ann double precision,
    quote_vol_30d_avg double precision,
    drawdown_90d double precision,
    bars_history_count integer NOT NULL,
    PRIMARY KEY (release_id, symbol, bar_date)
);

CREATE TABLE IF NOT EXISTS state.serving_fact_protocol_fundamental (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    snapshot_dt date NOT NULL,
    sector text NOT NULL,
    tvl_usd numeric(38,18),
    tvl_status text NOT NULL,
    fees_24h_usd numeric(38,18),
    fees_24h_status text NOT NULL,
    fees_7d_usd numeric(38,18),
    fees_7d_status text NOT NULL,
    fees_30d_usd numeric(38,18),
    fees_30d_status text NOT NULL,
    revenue_24h_usd numeric(38,18),
    revenue_24h_status text NOT NULL,
    revenue_7d_usd numeric(38,18),
    revenue_7d_status text NOT NULL,
    revenue_30d_usd numeric(38,18),
    revenue_30d_status text NOT NULL,
    fee_tvl_ann double precision,
    rev_tvl_ann double precision,
    rev_to_fee_ratio double precision,
    ps_fees_ann double precision,
    ps_rev_ann double precision,
    fundamental_coverage_ratio double precision NOT NULL,
    fundamental_tier text NOT NULL,
    _ingested_at timestamptz NOT NULL,
    PRIMARY KEY (release_id, symbol, snapshot_dt)
);

CREATE INDEX IF NOT EXISTS idx_serving_protocol_fundamental_dt
    ON state.serving_fact_protocol_fundamental (release_id, snapshot_dt DESC, symbol);

CREATE TABLE IF NOT EXISTS state.serving_fact_sector_correlation (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    as_of_dt date NOT NULL,
    pair_days_30d integer NOT NULL,
    corr_vs_btc_30d double precision,
    beta_vs_btc_30d double precision,
    ret_30d double precision,
    btc_ret_30d double precision,
    residual_return_30d double precision,
    PRIMARY KEY (release_id, symbol, as_of_dt)
);

CREATE TABLE IF NOT EXISTS state.serving_fact_sector_corr_matrix (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    sector_a text NOT NULL,
    sector_b text NOT NULL,
    as_of_dt date NOT NULL,
    pair_days_30d integer NOT NULL,
    sector_corr_30d double precision,
    PRIMARY KEY (release_id, sector_a, sector_b, as_of_dt)
);

CREATE TABLE IF NOT EXISTS state.serving_screener_score (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    sector text NOT NULL,
    is_active boolean NOT NULL,
    as_of_dt date NOT NULL,
    close numeric(38,18) NOT NULL,
    ret_7d double precision,
    ret_30d double precision,
    vol_30d_ann double precision,
    quote_vol_30d_avg double precision,
    avg_taker_buy_7d double precision,
    beta_vs_btc_30d double precision,
    residual_return_30d double precision,
    fundamental_snapshot_dt date,
    fundamental_age_days integer,
    fundamental_freshness text NOT NULL,
    tvl_usd numeric(38,18),
    fees_30d_usd numeric(38,18),
    revenue_30d_usd numeric(38,18),
    fee_tvl_ann double precision,
    fundamental_tier text NOT NULL,
    rank_momentum double precision,
    rank_taker_flow double precision,
    rank_liquidity double precision,
    rank_low_vol double precision,
    rank_fees double precision,
    rank_fee_tvl double precision,
    factors_available integer NOT NULL,
    data_completeness double precision NOT NULL,
    composite_score_weighted double precision,
    strict_fundamental_score double precision,
    ranking_status text NOT NULL,
    sector_rank integer,
    PRIMARY KEY (release_id, symbol, as_of_dt)
);

CREATE TABLE IF NOT EXISTS state.serving_insight_sector (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    sector text NOT NULL,
    as_of_dt date NOT NULL,
    asset_count integer NOT NULL,
    ranked_count integer NOT NULL,
    partial_count integer NOT NULL,
    not_rankable_count integer NOT NULL,
    tvl_reporting_assets integer NOT NULL,
    fees_reporting_assets integer NOT NULL,
    total_tvl_usd numeric(38,18),
    total_fees_30d_usd numeric(38,18),
    total_revenue_30d_usd numeric(38,18),
    sector_fee_tvl_ann double precision,
    avg_ret_7d double precision,
    avg_ret_30d double precision,
    avg_residual_return_30d double precision,
    avg_beta_vs_btc_30d double precision,
    avg_taker_buy_7d double precision,
    asia_avg_taker_buy_7d double precision,
    europe_avg_taker_buy_7d double precision,
    us_avg_taker_buy_7d double precision,
    asia_quote_vol_share_7d double precision,
    europe_quote_vol_share_7d double precision,
    us_quote_vol_share_7d double precision,
    PRIMARY KEY (release_id, sector, as_of_dt)
);

CREATE TABLE IF NOT EXISTS state.serving_feature_orderflow_daily (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    bar_date date NOT NULL,
    hours integer NOT NULL CHECK (hours BETWEEN 0 AND 24),
    net_by_hour double precision[] NOT NULL CHECK (array_length(net_by_hour, 1) = 24),
    net numeric(38,18),
    volume numeric(38,18),
    trades bigint,
    PRIMARY KEY (release_id, symbol, bar_date)
);

-- =============================================================================
-- History scope backing table (decoupled retrospective DefiLlama 90d series)
-- =============================================================================

CREATE TABLE IF NOT EXISTS state.serving_fact_defillama_history (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    symbol text NOT NULL,
    metric_date date NOT NULL,
    chain_name text,
    tvl_slug text,
    fees_slug text,
    _ingested_at timestamptz,
    tvl_usd numeric(38,18),
    tvl_status text NOT NULL,
    fees_usd numeric(38,18),
    fees_status text NOT NULL,
    revenue_usd numeric(38,18),
    revenue_status text NOT NULL,
    fees_7d_usd numeric(38,18),
    fees_30d_usd numeric(38,18),
    revenue_7d_usd numeric(38,18),
    revenue_30d_usd numeric(38,18),
    PRIMARY KEY (release_id, symbol, metric_date)
);

-- =============================================================================
-- Ops scope backing tables
-- =============================================================================

CREATE TABLE IF NOT EXISTS state.serving_pipeline_health (
    release_id text NOT NULL REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    dataset text NOT NULL,
    symbol text NOT NULL,
    sector text NOT NULL,
    is_configured boolean NOT NULL,
    watermark_utc timestamptz,
    latest_bar_utc timestamptz,
    latest_ingested_at timestamptz,
    lag_hours integer,
    freshness_status text NOT NULL,
    run_status text NOT NULL,
    evaluated_at_utc timestamptz NOT NULL,
    PRIMARY KEY (release_id, dataset, symbol)
);

CREATE TABLE IF NOT EXISTS state.serving_ops_quality_summary (
    release_id text PRIMARY KEY REFERENCES state.serving_releases(release_id) ON DELETE CASCADE,
    as_of_dt date,
    evaluated_at_utc timestamptz NOT NULL,
    total_assets integer NOT NULL,
    ranked_assets integer NOT NULL,
    partial_assets integer NOT NULL,
    stale_fundamental_assets integer NOT NULL,
    fresh_series integer NOT NULL,
    warn_series integer NOT NULL,
    stale_series integer NOT NULL,
    not_configured_series integer NOT NULL,
    okx_outliers_total integer NOT NULL,
    pipeline_status text NOT NULL
);
