"""Authoritative Serving table contracts shared by the WAP loader and audits."""
from dataclasses import dataclass


@dataclass(frozen=True)
class ServingTableSpec:
    name: str
    scope: str
    pg_table: str
    duckdb_schema: str
    duckdb_table: str
    columns: tuple[str, ...]
    pk: tuple[str, ...]
    required: bool = True
    control_sum_columns: tuple[str, ...] = ()
    time_column: str | None = None
    close_time_column: str | None = None
    custom_sql: str | None = None


HOURLY_ORDERFLOW_DAILY_SQL = """
with daily as (
    select
        symbol,
        bar_ts::date as bar_date,
        case
            when count(*) <> count(distinct bar_ts) then error('Duplicate hourly key')
            when bool_or(bar_ts <> date_trunc('hour', bar_ts)) then error('Invalid hourly time')
            else count(*) filter (where not is_missing)
        end as hours,
        sum(net_taker_flow_usd) as net,
        sum(quote_asset_volume) as volume,
        sum(number_of_trades) as trades,
        count(net_taker_flow_usd) as n_net,
        count(quote_asset_volume) as n_volume,
        count(number_of_trades) as n_trades,
        list(hour(bar_ts) order by bar_ts) as slots,
        list(case when not is_missing then net_taker_flow_usd::double end order by bar_ts) as flows
    from main_gold.feature_orderflow_1h
    cross join (select max(bar_date) as last_day from main_gold.fact_price_daily)
    where bar_ts::date between last_day - 89 and last_day
    group by symbol, bar_ts::date
)
select
    symbol,
    bar_date,
    hours::integer as hours,
    list_transform(range(24), lambda h: flows[list_position(slots, h)]) as net_by_hour,
    case when hours = 24 and n_net = 24 then net end as net,
    case when hours = 24 and n_volume = 24 then volume end as volume,
    case when hours = 24 and n_trades = 24 then trades end as trades
from daily
order by symbol, bar_date
"""

DEFILLAMA_HISTORY_SQL = """
select
    symbol,
    metric_date,
    chain_name,
    tvl_slug,
    fees_slug,
    _ingested_at,
    tvl_usd,
    tvl_status,
    fees_usd,
    fees_status,
    revenue_usd,
    revenue_status,
    fees_7d_usd,
    fees_30d_usd,
    revenue_7d_usd,
    revenue_30d_usd
from main_gold.fact_defillama_history
cross join (select max(metric_date) as last_day from main_gold.fact_defillama_history)
where metric_date between last_day - 89 and last_day
order by symbol, metric_date
"""


TABLE_SPECS: tuple[ServingTableSpec, ...] = (
    # Hourly scope
    ServingTableSpec(
        name="fact_price_1h",
        scope="hourly",
        pg_table="state.serving_fact_price_1h",
        duckdb_schema="main_gold",
        duckdb_table="fact_price_1h",
        columns=(
            "symbol", "sector", "bar_ts", "close_time", "bar_date",
            "open", "high", "low", "close", "volume", "quote_asset_volume",
            "number_of_trades", "prev_close_1h", "pct_return_1h", "_ingested_at",
        ),
        pk=("symbol", "bar_ts"),
        control_sum_columns=("close", "quote_asset_volume"),
        time_column="bar_ts",
        close_time_column="close_time",
    ),
    ServingTableSpec(
        name="feature_orderflow_1h",
        scope="hourly",
        pg_table="state.serving_feature_orderflow_1h",
        duckdb_schema="main_gold",
        duckdb_table="feature_orderflow_1h",
        columns=(
            "symbol", "sector", "bar_ts", "bar_date", "session_bucket", "is_missing",
            "quote_asset_volume", "number_of_trades", "pct_return_1h", "taker_buy_ratio",
            "taker_sell_quote_vol", "net_taker_flow_usd", "avg_trade_size_usd",
            "vol_zscore_24h", "_ingested_at",
        ),
        pk=("symbol", "bar_ts"),
        control_sum_columns=("quote_asset_volume", "net_taker_flow_usd"),
        time_column="bar_ts",
    ),
    ServingTableSpec(
        name="asset_baseline_7d",
        scope="hourly",
        pg_table="state.serving_asset_baseline_7d",
        duckdb_schema="main_gold",
        duckdb_table="asset_baseline_7d",
        columns=(
            "symbol", "sector", "as_of_bar_ts", "bars_available_7d", "baseline_status",
            "avg_vol_5m_usd", "std_vol_5m_usd", "avg_taker_buy_7d", "std_taker_buy_7d",
            "hourly_ret_std_7d", "avg_trade_size_7d",
        ),
        pk=("symbol",),
        time_column="as_of_bar_ts",
    ),
    # Daily scope
    ServingTableSpec(
        name="fact_price_daily",
        scope="daily",
        pg_table="state.serving_fact_price_daily",
        duckdb_schema="main_gold",
        duckdb_table="fact_price_daily",
        columns=(
            "symbol", "sector", "bar_date", "bar_ts", "close_time",
            "open", "high", "low", "close", "volume", "quote_asset_volume",
            "number_of_trades", "taker_buy_ratio", "pct_return_1d",
            "okx_close", "okx_close_diff_pct", "has_okx_reconciliation", "_ingested_at",
        ),
        pk=("symbol", "bar_date"),
        control_sum_columns=("close", "quote_asset_volume"),
        time_column="bar_date",
        close_time_column="close_time",
    ),
    ServingTableSpec(
        name="feature_technical_daily",
        scope="daily",
        pg_table="state.serving_feature_technical_daily",
        duckdb_schema="main_gold",
        duckdb_table="feature_technical_daily",
        columns=(
            "symbol", "sector", "bar_date", "close", "ret_1d", "ret_7d", "ret_30d",
            "ma_7", "ma_30", "dist_from_ma30_pct", "vol_30d_ann", "quote_vol_30d_avg",
            "drawdown_90d", "bars_history_count",
        ),
        pk=("symbol", "bar_date"),
        control_sum_columns=("close",),
        time_column="bar_date",
    ),
    ServingTableSpec(
        name="fact_protocol_fundamental",
        scope="daily",
        pg_table="state.serving_fact_protocol_fundamental",
        duckdb_schema="main_gold",
        duckdb_table="fact_protocol_fundamental",
        columns=(
            "symbol", "snapshot_dt", "sector",
            "tvl_usd", "tvl_status",
            "fees_24h_usd", "fees_24h_status",
            "fees_7d_usd", "fees_7d_status",
            "fees_30d_usd", "fees_30d_status",
            "revenue_24h_usd", "revenue_24h_status",
            "revenue_7d_usd", "revenue_7d_status",
            "revenue_30d_usd", "revenue_30d_status",
            "fee_tvl_ann", "rev_tvl_ann", "rev_to_fee_ratio", "ps_fees_ann", "ps_rev_ann",
            "fundamental_coverage_ratio", "fundamental_tier", "_ingested_at",
        ),
        pk=("symbol", "snapshot_dt"),
        required=False,
        control_sum_columns=("tvl_usd", "fees_30d_usd", "revenue_30d_usd"),
        time_column="snapshot_dt",
    ),
    ServingTableSpec(
        name="fact_sector_correlation",
        scope="daily",
        pg_table="state.serving_fact_sector_correlation",
        duckdb_schema="main_gold",
        duckdb_table="fact_sector_correlation",
        columns=(
            "symbol", "sector", "as_of_dt", "pair_days_30d",
            "corr_vs_btc_30d", "beta_vs_btc_30d", "ret_30d", "btc_ret_30d",
            "residual_return_30d",
        ),
        pk=("symbol", "as_of_dt"),
        time_column="as_of_dt",
    ),
    ServingTableSpec(
        name="fact_sector_corr_matrix",
        scope="daily",
        pg_table="state.serving_fact_sector_corr_matrix",
        duckdb_schema="main_gold",
        duckdb_table="fact_sector_corr_matrix",
        columns=("sector_a", "sector_b", "as_of_dt", "pair_days_30d", "sector_corr_30d"),
        pk=("sector_a", "sector_b", "as_of_dt"),
        time_column="as_of_dt",
    ),
    ServingTableSpec(
        name="screener_score",
        scope="daily",
        pg_table="state.serving_screener_score",
        duckdb_schema="main_gold",
        duckdb_table="screener_score",
        columns=(
            "symbol", "sector", "is_active", "as_of_dt", "close",
            "ret_7d", "ret_30d", "vol_30d_ann", "quote_vol_30d_avg", "avg_taker_buy_7d",
            "beta_vs_btc_30d", "residual_return_30d",
            "fundamental_snapshot_dt", "fundamental_age_days", "fundamental_freshness",
            "tvl_usd", "fees_30d_usd", "revenue_30d_usd", "fee_tvl_ann", "fundamental_tier",
            "rank_momentum", "rank_taker_flow", "rank_liquidity", "rank_low_vol",
            "rank_fees", "rank_fee_tvl", "factors_available", "data_completeness",
            "composite_score_weighted", "strict_fundamental_score",
            "ranking_status", "sector_rank",
        ),
        pk=("symbol", "as_of_dt"),
        control_sum_columns=("close", "tvl_usd", "fees_30d_usd", "revenue_30d_usd"),
        time_column="as_of_dt",
    ),
    ServingTableSpec(
        name="insight_sector",
        scope="daily",
        pg_table="state.serving_insight_sector",
        duckdb_schema="main_gold",
        duckdb_table="insight_sector",
        columns=(
            "sector", "as_of_dt", "asset_count", "ranked_count", "partial_count",
            "not_rankable_count", "tvl_reporting_assets", "fees_reporting_assets",
            "total_tvl_usd", "total_fees_30d_usd", "total_revenue_30d_usd",
            "sector_fee_tvl_ann", "avg_ret_7d", "avg_ret_30d", "avg_residual_return_30d",
            "avg_beta_vs_btc_30d", "avg_taker_buy_7d", "asia_avg_taker_buy_7d",
            "europe_avg_taker_buy_7d", "us_avg_taker_buy_7d",
            "asia_quote_vol_share_7d", "europe_quote_vol_share_7d", "us_quote_vol_share_7d",
        ),
        pk=("sector", "as_of_dt"),
        control_sum_columns=("total_tvl_usd", "total_fees_30d_usd", "total_revenue_30d_usd"),
        time_column="as_of_dt",
    ),
    ServingTableSpec(
        name="feature_orderflow_daily",
        scope="daily",
        pg_table="state.serving_feature_orderflow_daily",
        duckdb_schema="main_gold",
        duckdb_table="feature_orderflow_1h",
        columns=("symbol", "bar_date", "hours", "net_by_hour", "net", "volume", "trades"),
        pk=("symbol", "bar_date"),
        required=False,
        control_sum_columns=("net", "volume"),
        time_column="bar_date",
        custom_sql=HOURLY_ORDERFLOW_DAILY_SQL,
    ),
    # History scope (decoupled retrospective DefiLlama 90d series)
    ServingTableSpec(
        name="fact_defillama_history",
        scope="history",
        pg_table="state.serving_fact_defillama_history",
        duckdb_schema="main_gold",
        duckdb_table="fact_defillama_history",
        columns=(
            "symbol", "metric_date", "chain_name", "tvl_slug", "fees_slug", "_ingested_at",
            "tvl_usd", "tvl_status", "fees_usd", "fees_status", "revenue_usd", "revenue_status",
            "fees_7d_usd", "fees_30d_usd", "revenue_7d_usd", "revenue_30d_usd",
        ),
        pk=("symbol", "metric_date"),
        required=True,
        control_sum_columns=("tvl_usd", "fees_30d_usd", "revenue_30d_usd"),
        time_column="metric_date",
        custom_sql=DEFILLAMA_HISTORY_SQL,
    ),
    # Ops scope
    ServingTableSpec(
        name="pipeline_health",
        scope="ops",
        pg_table="state.serving_pipeline_health",
        duckdb_schema="main_ops",
        duckdb_table="ops_symbol_freshness",
        columns=(
            "dataset", "symbol", "sector", "is_configured",
            "watermark_utc", "latest_bar_utc", "latest_ingested_at",
            "lag_hours", "freshness_status", "run_status", "evaluated_at_utc",
        ),
        pk=("dataset", "symbol"),
        time_column="evaluated_at_utc",
    ),
    ServingTableSpec(
        name="ops_quality_summary",
        scope="ops",
        pg_table="state.serving_ops_quality_summary",
        duckdb_schema="main_ops",
        duckdb_table="ops_quality_summary",
        columns=(
            "as_of_dt", "evaluated_at_utc", "total_assets", "ranked_assets",
            "partial_assets", "stale_fundamental_assets", "fresh_series",
            "warn_series", "stale_series", "not_configured_series",
            "okx_outliers_total", "pipeline_status",
        ),
        pk=(),
        time_column="evaluated_at_utc",
    ),
)

SPECS_BY_SCOPE: dict[str, tuple[ServingTableSpec, ...]] = {
    scope: tuple(spec for spec in TABLE_SPECS if spec.scope == scope)
    for scope in ("hourly", "daily", "history", "ops")
}
