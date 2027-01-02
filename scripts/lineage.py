"""Regenerate the public dataset catalog, column lineage and schema contract from dbt + Serving."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from dashboard.data import OPTIONAL, QUERIES
from src.load.tables import TABLE_SPECS
from src.ops.quality_governance import detect_breaking_changes

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "web/frontend/src/catalog.ts"
HARNESS_CATALOG = ROOT / "web/backend/harness/catalog.json"
DEFAULT_OWNER = "crypto-quant-data"

INPUTS = {
    "brz_ohlcv_1h": ["Binance 1H / Raw"],
    "brz_ohlcv_1d": ["Binance 1D / Raw"],
    "brz_okx_ohlcv_1d": ["OKX 1D / Raw"],
    "brz_defillama_daily": ["DeFiLlama / Snapshot"],
    "fact_defillama_history": ["DeFiLlama / Reconstructed history"],
    "stg_deribit_options": ["Deribit / Hourly snapshot"],
    "dim_asset_universe": ["Universe / CSV"],
}

SLA_HOURS = {
    "hourly": 3,
    "ops": 3,
    "deribit": 3,
    "daily": 30,
    "history": 54,
}

OPTION_CHAIN_COLUMNS = (
    "currency", "expiry", "strike", "side", "as_of", "oi", "iv", "underlying", "snapshot_hour",
)

GRAIN_BY_VIEW = {
    "fact_price_1h": "1 row per (symbol, UTC hour)",
    "feature_orderflow_1h": "1 row per (symbol, UTC hour) on gap-filled spine",
    "asset_baseline_7d": "1 row per active symbol (rolling 168h)",
    "fact_price_daily": "1 row per (symbol, UTC day)",
    "feature_technical_daily": "1 row per (symbol, UTC day)",
    "fact_protocol_fundamental": "1 row per (symbol, capture UTC day)",
    "fact_defillama_history": "1 row per (symbol, historical UTC day)",
    "fact_sector_correlation": "1 row per (symbol, as_of UTC day)",
    "fact_sector_corr_matrix": "1 row per (sector_a, sector_b, as_of UTC day)",
    "screener_score": "1 row per (symbol, as_of UTC day)",
    "insight_sector": "1 row per (sector, as_of UTC day)",
    "feature_orderflow_daily": "1 row per (symbol, UTC day) aggregated from 24 hourly slots",
    "pipeline_health": "1 row per (dataset, symbol)",
    "ops_quality_summary": "1 summary row per ops release",
    "option_chain": "1 row per (currency, expiry, strike, side) in active slot",
}

COLUMN_GLOSSARY = {
    "symbol": ("text", "Canonical ticker from dim_asset_universe"),
    "sector": ("text", "Asset sector classification (SCD2)"),
    "bar_ts": ("UTC timestamptz", "Closed candle open timestamp in UTC"),
    "close_time": ("UTC timestamptz", "Closed candle end timestamp in UTC"),
    "bar_date": ("UTC date", "UTC calendar date of candle"),
    "as_of_dt": ("UTC date", "Evaluation cutoff date in UTC"),
    "as_of_bar_ts": ("UTC timestamptz", "Latest hourly bar included in rolling window"),
    "snapshot_dt": ("UTC date", "Actual UTC capture date of DeFiLlama snapshot"),
    "metric_date": ("UTC date", "Historical UTC date in reconstructed DeFi series"),
    "open": ("USDT", "Candle opening price"),
    "high": ("USDT", "Candle highest price"),
    "low": ("USDT", "Candle lowest price"),
    "close": ("USDT", "Candle closing price"),
    "okx_close": ("USDT", "Cross-exchange OKX daily closing price"),
    "okx_close_diff_pct": ("ratio", "Relative close spread between Binance and OKX"),
    "volume": ("base asset", "Base asset traded volume"),
    "quote_asset_volume": ("USDT", "Quote asset traded volume"),
    "number_of_trades": ("count", "Number of executed spot trades"),
    "taker_buy_ratio": ("ratio [0,1]", "Share of quote volume initiated by taker buys"),
    "taker_sell_quote_vol": ("USDT", "Quote volume initiated by taker sells"),
    "net_taker_flow_usd": ("USDT", "Net taker flow (buy minus sell volume)"),
    "is_missing": ("boolean", "True when hourly slot is a gap on the time spine"),
    "tvl_usd": ("USD", "Total Value Locked across configured protocol/chain"),
    "fees_usd": ("USD", "Daily protocol fees"),
    "fees_30d_usd": ("USD", "Trailing 30-day protocol fees"),
    "revenue_usd": ("USD", "Daily protocol revenue"),
    "revenue_30d_usd": ("USD", "Trailing 30-day protocol revenue"),
    "fee_tvl_ann": ("ratio", "Annualized fees divided by TVL"),
    "composite_score_weighted": ("score [0,1]", "Weighted cross-sectional multi-factor percentile score"),
    "ranking_status": ("enum", "RANKED (6/6), PARTIAL (3-5/6) or NOT_RANKABLE; ranked separately per status"),
    "sector_rank": ("count", "Within-sector dense rank partitioned separately for RANKED vs PARTIAL"),
    "data_completeness": ("ratio [0,1]", "Share of required factors available at cutoff"),
    "avg_vol_5m_usd": ("USD", "Display-only linear 1H/12 volume estimate; excluded from ML features"),
    "std_vol_5m_usd": ("USD", "Display-only linear 1H/12 dispersion estimate; not true 5m variance, excluded from ML"),
    "watermark_utc": ("UTC timestamptz", "Latest committed event watermark per dataset/symbol"),
    "run_status": ("enum", "FRESH, WARN, STALE or NOT_CONFIGURED"),
    "currency": ("enum", "Underlying option currency (BTC or ETH)"),
    "expiry": ("UTC date", "Option contract expiration date"),
    "strike": ("USD", "Option strike price"),
    "side": ("enum", "C (Call) or P (Put)"),
    "oi": ("contracts", "Open interest reported by Deribit"),
    "iv": ("percent", "Implied volatility percentage"),
    "underlying": ("USD", "Deribit underlying reference price"),
    "snapshot_hour": ("UTC timestamptz", "Immutable hourly Deribit capture slot"),
    "as_of": ("UTC timestamptz", "Time of the options quote"),
    "avg_beta_vs_btc_30d": ("coefficient", "Sector mean of asset betas against BTC over 30 days"),
    "avg_residual_return_30d": ("ratio", "Sector mean of BTC-adjusted returns over 30 days"),
    "avg_taker_buy_7d": ("ratio", "Mean share bought by takers over seven days"),
    "avg_trade_size_7d": ("USDT/trade", "Mean trade size over seven days"),
    "bars_available_7d": ("count", "Available hourly candles in the trailing seven days"),
    "beta_vs_btc_30d": ("coefficient", "Sensitivity of daily returns to BTC over 30 days"),
    "btc_ret_30d": ("ratio", "BTC return over 30 days"),
    "chain_name": ("text", "Chain identifier used by DefiLlama"),
    "corr_vs_btc_30d": ("correlation", "Correlation of paired daily returns with BTC over 30 days"),
    "dataset": ("identifier", "Source dataset monitored for freshness"),
    "factors_available": ("count", "Available factors among the six screener inputs"),
    "fees_reporting_assets": ("count", "Assets reporting fees within the sector"),
    "fees_slug": ("identifier", "DefiLlama fees adapter identifier"),
    "fresh_series": ("count", "Source and asset combinations within freshness limits"),
    "fundamental_coverage_ratio": ("ratio", "Fraction of applicable fundamental metrics available"),
    "hourly_ret_std_7d": ("ratio", "Dispersion of hourly returns over seven days"),
    "hours": ("count", "Covered hourly slots on this UTC date"),
    "ma_30": ("USDT", "Mean closing price over 30 daily observations"),
    "ma_7": ("USDT", "Mean closing price over seven daily observations"),
    "net_by_hour": ("USDT[24]", "Signed taker flow by UTC hour, missing hours are null"),
    "net": ("USDT", "Sum of signed taker flow for a complete UTC day"),
    "not_configured_series": ("count", "Asset and dataset combinations without a mapping"),
    "okx_outliers_total": ("count", "Close price divergences above the OKX reconciliation threshold"),
    "pair_days_30d": ("days", "Shared return observations within the 30-day window"),
    "partial_assets": ("count", "Assets with partial factor coverage"),
    "prev_close_1h": ("USDT", "Close of the immediately preceding hourly candle"),
    "ps_fees_ann": ("multiple", "Valuation over annualized fees, reserved until valuation is available"),
    "ps_rev_ann": ("multiple", "Valuation over annualized revenue, reserved until valuation is available"),
    "quote_vol_30d_avg": ("USDT/day", "Mean daily traded quote value in the 30-day window"),
    "ranked_assets": ("count", "Assets with a screener rank"),
    "residual_return_30d": ("ratio", "Return after removing the BTC beta component over 30 days"),
    "rev_to_fee_ratio": ("ratio", "Protocol revenue divided by fees"),
    "rev_tvl_ann": ("ratio", "Annualized protocol revenue divided by locked value"),
    "sector_a": ("text", "Row sector of the return correlation matrix"),
    "sector_b": ("text", "Column sector of the return correlation matrix"),
    "sector_corr_30d": ("correlation", "Correlation of paired sector returns over 30 days"),
    "sector_fee_tvl_ann": ("ratio", "Annualized sector fees relative to locked value"),
    "session_bucket": ("enum", "UTC trading session for the hourly candle"),
    "stale_fundamental_assets": ("count", "Assets with stale fundamental snapshots"),
    "stale_series": ("count", "Source and asset combinations past the stale limit"),
    "std_taker_buy_7d": ("ratio", "Dispersion of hourly taker buy shares over seven days"),
    "strict_fundamental_score": ("score [0,1]", "Weighted screener score requiring all six factors"),
    "total_assets": ("count", "Assets included in the quality summary"),
    "trades": ("count", "Executed trades across the UTC day"),
    "tvl_reporting_assets": ("count", "Assets reporting locked value within the sector"),
    "tvl_slug": ("identifier", "DefiLlama protocol identifier for locked value"),
    "warn_series": ("count", "Source and asset combinations in warning state"),
    "_ingested_at": ("UTC timestamptz", "Ingestion receipt timestamp for point-in-time auditing"),
}


def _describe_column(col: str, source_model: str) -> dict[str, str]:
    if col in COLUMN_GLOSSARY:
        unit, glossary = COLUMN_GLOSSARY[col]
    elif col.startswith("rank_"):
        unit, glossary = "percentile [0,1]", "Within-sector percentile for " + col[5:].replace("_", " ")
    elif col.endswith("_avg_taker_buy_7d"):
        unit, glossary = "ratio", f"Seven-day mean taker buy share in the {col.split('_')[0].upper()} session"
    elif col.endswith("_quote_vol_share_7d"):
        unit, glossary = "ratio", f"Seven-day share of quote volume in the {col.split('_')[0].upper()} session"
    elif col.endswith("_usd"):
        unit, glossary = "USD", f"USD metric {col}"
    elif col.endswith("_pct") or col.startswith(("ret_", "pct_return", "avg_ret", "drawdown", "vol_")):
        unit, glossary = "ratio", f"Return/volatility metric {col}"
    elif col.endswith("_status") or col.endswith("_freshness") or col.endswith("_tier"):
        unit, glossary = "enum", f"Quality/availability classification {col}"
    elif col.endswith("_at") or col.endswith("_utc") or col.endswith("_ts"):
        unit, glossary = "UTC timestamptz", f"UTC timestamp {col}"
    elif col.endswith("_dt") or col.endswith("_date"):
        unit, glossary = "UTC date", f"UTC calendar date {col}"
    elif col.endswith("_count") or col.endswith("_days") or col.endswith("_hours") or col.endswith("_rank"):
        unit, glossary = "count", f"Integer count/rank {col}"
    elif col.startswith(("has_", "is_")):
        unit, glossary = "boolean", f"Boolean indicator {col}"
    else:
        unit, glossary = "value", f"Published field {col}"
    return {"name": col, "unit": unit, "glossary": glossary, "source": f"{source_model}.{col}"}


def _schema_hash(scope: str, keys: list[str], columns: list[dict[str, str]]) -> str:
    payload = json.dumps(
        {"scope": scope, "keys": keys, "columns": [(c["name"], c["unit"]) for c in columns]},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:12]


def _downstream_impact(parents: dict[str, list[str]], views: dict[str, dict]) -> dict[str, list[str]]:
    children: dict[str, set[str]] = {}
    for node, deps in parents.items():
        for dep in deps:
            children.setdefault(dep, set()).add(node)

    def reachable(start: str) -> set[str]:
        seen, stack = set(), [start]
        while stack:
            cur = stack.pop()
            for nxt in children.get(cur, ()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        return seen

    impact = {}
    for name, view in views.items():
        affected_models = reachable(view["model"]) | {view["model"]}
        affected_views = sorted(
            other for other, spec in views.items()
            if other != name and (spec["model"] in affected_models or view["model"] in spec.get("inputs", []))
        )
        impact[name] = affected_views
    return impact


def catalog(manifest):
    parents = {}
    for node in manifest["nodes"].values():
        if node["resource_type"] not in {"seed", "snapshot", "model"}:
            continue
        name = node["name"]
        refs = {ref.split(".")[-1] for ref in node["depends_on"].get("nodes", [])}
        parents[name] = sorted(refs.union(INPUTS.get(name, [])))

    views = {}
    for s in TABLE_SPECS:
        cols = [_describe_column(c, s.duckdb_table) for c in s.columns]
        views[s.name] = dict(
            scope=s.scope,
            owner=DEFAULT_OWNER,
            grain=GRAIN_BY_VIEW.get(s.name, f"1 row per ({', '.join(s.pk) or 'release'})"),
            timezone="UTC",
            sla_hours=SLA_HOURS[s.scope],
            schema_version="v1",
            schema_hash=_schema_hash(s.scope, list(s.pk), cols),
            keys=list(s.pk),
            model=s.duckdb_table,
            columns=cols,
            outputs=[],
        )
    opt_cols = [_describe_column(c, "fact_deribit_options") for c in OPTION_CHAIN_COLUMNS]
    views["option_chain"] = dict(
        scope="deribit",
        owner=DEFAULT_OWNER,
        grain=GRAIN_BY_VIEW["option_chain"],
        timezone="UTC",
        sla_hours=SLA_HOURS["deribit"],
        schema_version="v1",
        schema_hash=_schema_hash("deribit", ["currency", "expiry", "strike", "side"], opt_cols),
        keys=["currency", "expiry", "strike", "side"],
        model="fact_deribit_options",
        columns=opt_cols,
        outputs=[],
    )
    for key, query in (QUERIES | OPTIONAL).items():
        for table in set(re.findall(r"serving\.(\w+)", query)):
            views[table]["outputs"].append(key)
    for name, view in views.items():
        view["outputs"] = sorted(view["outputs"])
        if view["model"] not in parents:
            raise ValueError(f"Missing dbt node for {name}")
    # These inputs are joined by the Python publisher, outside dbt.
    views["feature_orderflow_daily"]["inputs"] = ["fact_price_daily"]
    views["pipeline_health"]["inputs"] = ["Ingestion watermark"]

    impacts = _downstream_impact(parents, views)
    for name, view in views.items():
        view["downstream_impact"] = impacts[name]
    return dict(parents=parents, views=views)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--check", action="store_true")
    cli.add_argument("--base", help="Git commit containing the previous consumer contract")
    args = cli.parse_args()
    with TemporaryDirectory() as folder:
        root = Path(folder).as_posix()
        env = dict(os.environ, DBT_TARGET_PATH=root, DBT_LOG_PATH=root,
                   DBT_SEND_ANONYMOUS_USAGE_STATS="false", DUCKDB_PATH=":memory:")
        variables = dict(deribit_file="fixture.parquet", defillama_history_end="2026-12-31", lake_root=root)
        subprocess.run(["dbt", "parse", "--profiles-dir", ".", "--vars", json.dumps(variables)],
                       cwd=ROOT / "dbt", env=env, check=True, timeout=90)
        result = catalog(json.loads((Path(root) / "manifest.json").read_text(encoding="utf-8")))
    payload_json = json.dumps(result, sort_keys=True, indent=2) + "\n"
    text = "// Generated by python -m scripts.lineage\nexport default " + payload_json
    if args.base:
        if not re.fullmatch("[0-9a-f]{40}", args.base):
            raise ValueError("Expected full Git SHA")
        previous = subprocess.check_output(
            ["git", "show", f"{args.base}:web/frontend/src/catalog.ts"], cwd=ROOT, encoding="utf-8"
        )
        baseline = json.JSONDecoder().raw_decode(previous.split("export default ", 1)[1])[0]
        for change in detect_breaking_changes(baseline, result):
            if change["severity"] == "breaking":
                raise SystemExit(f"Breaking contract: {change}")
    if args.check:
        if OUTPUT.read_text(encoding="utf-8") != text:
            raise SystemExit("Lineage drift: run python -m scripts.lineage")
        if not HARNESS_CATALOG.is_file() or HARNESS_CATALOG.read_text(encoding="utf-8") != payload_json:
            raise SystemExit("Harness catalog drift: run python -m scripts.lineage")
    else:
        OUTPUT.write_text(text, encoding="utf-8", newline="\n")
        HARNESS_CATALOG.parent.mkdir(parents=True, exist_ok=True)
        HARNESS_CATALOG.write_text(payload_json, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
