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

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "web/frontend/src/catalog.ts"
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
    "ranking_status": ("enum", "RANKED, PARTIAL or NOT_RANKABLE by factor coverage"),
    "data_completeness": ("ratio [0,1]", "Share of required factors available at cutoff"),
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
    "_ingested_at": ("UTC timestamptz", "Ingestion receipt timestamp for point-in-time auditing"),
}


def _describe_column(col: str, source_model: str) -> dict[str, str]:
    if col in COLUMN_GLOSSARY:
        unit, glossary = COLUMN_GLOSSARY[col]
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


def detect_breaking_changes(previous: dict, current: dict) -> list[dict[str, str]]:
    """Compare two catalog snapshots and flag schema/contract breaking vs additive changes (G5/G7)."""
    changes: list[dict[str, str]] = []
    prev_views = previous.get("views", {})
    curr_views = current.get("views", {})

    for name, old in sorted(prev_views.items()):
        if name not in curr_views:
            changes.append({"severity": "breaking", "view": name, "kind": "view_removed",
                            "detail": f"Serving view '{name}' was removed"})
            continue
        new = curr_views[name]
        if old.get("scope") != new.get("scope"):
            changes.append({"severity": "breaking", "view": name, "kind": "scope_changed",
                            "detail": f"Scope changed from {old.get('scope')} to {new.get('scope')}"})
        if old.get("keys") != new.get("keys"):
            changes.append({"severity": "breaking", "view": name, "kind": "pk_changed",
                            "detail": f"Primary key changed from {old.get('keys')} to {new.get('keys')}"})
        old_cols = {c["name"]: c for c in old.get("columns", [])}
        new_cols = {c["name"]: c for c in new.get("columns", [])}
        for col, o_meta in sorted(old_cols.items()):
            if col not in new_cols:
                changes.append({"severity": "breaking", "view": name, "kind": "column_removed",
                                "detail": f"Column '{col}' removed from serving.{name}"})
            elif o_meta.get("unit") != new_cols[col].get("unit"):
                changes.append({"severity": "breaking", "view": name, "kind": "unit_changed",
                                "detail": f"Column '{col}' unit changed from {o_meta.get('unit')} to {new_cols[col].get('unit')}"})
        for col in sorted(new_cols.keys() - old_cols.keys()):
            changes.append({"severity": "additive", "view": name, "kind": "column_added",
                            "detail": f"Column '{col}' added to serving.{name}"})

    for name in sorted(curr_views.keys() - prev_views.keys()):
        changes.append({"severity": "additive", "view": name, "kind": "view_added",
                        "detail": f"Serving view '{name}' added"})
    return changes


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
    args = cli.parse_args()
    with TemporaryDirectory() as folder:
        root = Path(folder).as_posix()
        env = dict(os.environ, DBT_TARGET_PATH=root, DBT_LOG_PATH=root,
                   DBT_SEND_ANONYMOUS_USAGE_STATS="false", DUCKDB_PATH=":memory:")
        variables = dict(deribit_file="fixture.parquet", defillama_history_end="2026-12-31", lake_root=root)
        subprocess.run(["dbt", "parse", "--profiles-dir", ".", "--vars", json.dumps(variables)],
                       cwd=ROOT / "dbt", env=env, check=True, timeout=90)
        result = catalog(json.loads((Path(root) / "manifest.json").read_text(encoding="utf-8")))
    text = "// Generated by python -m scripts.lineage\nexport default " + json.dumps(
        result, sort_keys=True, indent=2) + "\n"
    if args.check:
        if OUTPUT.read_text(encoding="utf-8") != text:
            raise SystemExit("Lineage drift: run python -m scripts.lineage")
    else:
        OUTPUT.write_text(text, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
