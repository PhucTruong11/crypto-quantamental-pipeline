"""Bounded read contract shared by the Serving reader and the offline preview."""
from datetime import date, datetime
from decimal import Decimal
from math import isfinite

PRICE_DAYS = 730
MAX_BARS = PRICE_DAYS * 100

# Only these fixed statements can be issued by the dashboard reader.
QUERIES = {
    "bars": f"""select symbol, bar_date as day, open, high, low, close,
               quote_asset_volume as volume, pct_return_1d as change_1d,
               taker_buy_ratio as buy, okx_close as okx
               from serving.fact_price_daily
               where bar_date >= (select max(bar_date) from serving.fact_price_daily) - {PRICE_DAYS - 1}
               order by symbol, bar_date limit {MAX_BARS + 1}""",
    "assets": """select symbol, sector, as_of_dt as day, ret_7d, ret_30d, vol_30d_ann,
                 beta_vs_btc_30d as beta, fundamental_snapshot_dt as snapshot,
                 fundamental_freshness as freshness, ranking_status as status,
                 composite_score_weighted as score, factors_available as factors, sector_rank as position
                 from serving.screener_score where is_active order by symbol limit 101""",
    "sectors": """select sector, as_of_dt as day, asset_count, avg_ret_7d, avg_ret_30d, avg_taker_buy_7d
                  from serving.insight_sector order by avg_ret_30d desc nulls last limit 100""",
    "matrix": """select sector_a, sector_b, as_of_dt as day, sector_corr_30d as corr, pair_days_30d as pairs
                 from serving.fact_sector_corr_matrix limit 1000""",
    "defi": """select symbol, sector, snapshot_dt as day, tvl_usd as tvl, fees_30d_usd as fees,
               revenue_30d_usd as revenue, tvl_status, fees_30d_status, revenue_30d_status
               from serving.fact_protocol_fundamental where snapshot_dt in
               (select distinct snapshot_dt from serving.fact_protocol_fundamental
                order by snapshot_dt desc limit 31) order by snapshot_dt desc, symbol limit 3101""",
    "snapshot_days": """select distinct snapshot_dt as day from serving.fact_protocol_fundamental
                        order by snapshot_dt desc limit 366""",
    "baseline": """select symbol, as_of_bar_ts as last_hour, bars_available_7d as bars,
                   baseline_status as status, avg_taker_buy_7d as buy
                   from serving.asset_baseline_7d order by symbol limit 101""",
    "quality": """select min(bar_date) as first_day, max(bar_date) as last_day,
                  count(*) as candles, count(okx_close_diff_pct) as compared,
                  count(*) filter (where okx_close_diff_pct > 0.01) as anomalies
                  from serving.fact_price_daily""",
    "exceptions": """select symbol, bar_date as day, close, okx_close, okx_close_diff_pct as spread
                     from serving.fact_price_daily where okx_close_diff_pct > 0.01
                     order by bar_date desc, symbol limit 100""",
}

# 24 visible hourly candles and 29 earlier closes for SMA 30.
HOURLY_BARS = 24 + 29
OPTIONAL = {
    "hourly_bars": f"""select symbol, bar_ts, open, high, low, close, quote_asset_volume as volume
               from serving.fact_price_1h
               where close_time < current_timestamp
                 and bar_ts > (select max(bar_ts) from serving.fact_price_1h
                               where close_time < current_timestamp) - interval '{HOURLY_BARS} hours'
               order by bar_ts, symbol limit {HOURLY_BARS * 100 + 1}""",
    "flow": """select symbol, bar_ts, session_bucket as session_name, is_missing,
               quote_asset_volume as volume, taker_sell_quote_vol as sell,
               net_taker_flow_usd as net, number_of_trades as trades, vol_zscore_24h as z
               from serving.feature_orderflow_1h
               where bar_ts > (select max(bar_ts) from serving.feature_orderflow_1h) - interval '168 hours'
               order by bar_ts, symbol limit 16801""",
    "options": """select currency, expiry, strike, side, as_of, oi, iv, underlying
                  from serving.option_chain where currency in ('BTC', 'ETH') limit 10001""",
    "ops": """select dataset, symbol, watermark_utc, run_status, published_at
              from serving.pipeline_health order by dataset, symbol limit 500""",
    "hourly_days": """select symbol, bar_date as day, hours, net_by_hour, net, volume, trades
                      from serving.feature_orderflow_daily
                      where bar_date >= (select max(bar_date) from serving.fact_price_daily) - 89
                        and bar_date <= (select max(bar_date) from serving.fact_price_daily)
                      order by symbol, bar_date limit 9001""",
    "defi_history": """select symbol, metric_date as day, tvl_usd as tvl, fees_usd as fees,
                       revenue_usd as revenue, fees_30d_usd as fees_30d, revenue_30d_usd as revenue_30d,
                       tvl_status, fees_status, revenue_status
                       from serving.fact_defillama_history
                       where metric_date >= (select max(bar_date) from serving.fact_price_daily) - 89
                         and metric_date <= (select max(bar_date) from serving.fact_price_daily)
                       order by symbol, metric_date limit 9001""",
}


def display_value(value):
    if isinstance(value, date | datetime):
        return value.isoformat()
    if isinstance(value, Decimal | float):
        return float(value) if isfinite(value) else None
    if isinstance(value, list):
        return [display_value(item) for item in value]
    return value


def records(rows):
    return [{k: display_value(v) for k, v in row.items()} for row in rows]


def read_serving(db):
    rows = read_versioned_serving(db)[1]
    rows.pop("lineage", None)
    rows.pop("cutoffs", None)
    return rows


def read_versioned_serving(db, previous=None):
    """Return (revision, rows). None rows means the exact prior WAP snapshot is current."""
    from psycopg.rows import dict_row

    with db.transaction(), db.cursor(row_factory=dict_row) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("select table_name from information_schema.tables where table_schema='serving'")
        tables = {row["table_name"] for row in cur}
        if "screener_score" not in tables:
            return None, {}
        revision = None
        # Read pointers and rows in the same snapshot. Options publish outside WAP.
        cutoffs = {}
        lineage = {}
        if "serving_releases" in tables:
            releases = list(cur.execute(
                "SELECT scope, release_id, published_seq, checksum_sha256, as_of_utc, "
                "published_at, source_hourly_release_id, row_counts "
                "FROM serving.serving_releases WHERE is_current AND status='PUBLISHED' ORDER BY scope"
            ))
            cutoffs = {r["scope"]: display_value(r["as_of_utc"]) for r in releases}
            health_by_scope = {}
            if "release_health" in tables:
                for hr in cur.execute(
                    "SELECT scope, publish_health, coverage_summary "
                    "FROM serving.release_health WHERE is_current AND status='PUBLISHED'"
                ):
                    health_by_scope[hr["scope"]] = hr
            # Allowlist public audit fields. Never expose paths, run logs or DB error text.
            for r in releases:
                entry = {
                    key: display_value(r.get(key)) for key in (
                        "release_id", "published_seq", "published_at", "source_hourly_release_id",
                        "checksum_sha256", "row_counts",
                    )
                }
                hr = health_by_scope.get(r["scope"])
                if hr:
                    if hr.get("publish_health"):
                        entry["publish_health"] = hr["publish_health"]
                    if isinstance(hr.get("coverage_summary"), dict) and hr["coverage_summary"]:
                        entry["coverage"] = hr["coverage_summary"]
                lineage[r["scope"]] = entry
            if releases and ("option_chain" not in tables or "deribit_snapshot" in tables):
                active = tuple((r["scope"], r["release_id"], r["published_seq"], r["checksum_sha256"],
                                r["as_of_utc"]) for r in releases)
                # Options are immutable per UTC slot and commit independently of Binance.
                slot = None
                if "option_chain" in tables:
                    slot = cur.execute("SELECT slot FROM serving.deribit_snapshot").fetchone()["slot"]
                    lineage["deribit"] = {"slot": display_value(slot)}
                revision = (frozenset(tables), active, slot)
                if previous == revision:
                    return revision, None
        queries = dict(QUERIES)
        for key, table in [("ops", "pipeline_health"),
                           ("hourly_bars", "fact_price_1h"),
                           ("flow", "feature_orderflow_1h"), ("options", "option_chain"),
                           ("hourly_days", "feature_orderflow_daily"),
                           ("defi_history", "fact_defillama_history")]:
            if table in tables:
                queries[key] = OPTIONAL[key]
        rows = {name: records(cur.execute(sql)) for name, sql in queries.items()}
        return revision, {**rows, "cutoffs": cutoffs, "lineage": lineage}


def read_preview(folder):
    import pyarrow.parquet as pq

    extra = [k for k in ("hourly_bars", "flow", "options", "hourly_days", "defi_history") if (folder / f"{k}.parquet").is_file()]
    return {key: records(pq.ParquetFile(folder / f"{key}.parquet").read().to_pylist())
            for key in [*QUERIES, *extra]}


def validate(data):
    if not data or not data["bars"] or not data["assets"]:
        return False
    if len(data["assets"]) > 100 or len(data["bars"]) > MAX_BARS:
        raise ValueError("Snapshot exceeds dashboard limit")
    if len(data.get("hourly_bars", [])) > HOURLY_BARS * 100:
        raise ValueError("Truncated hourly prices")
    if len(data.get("flow", [])) > 16800 or len(data.get("options", [])) > 10000:
        raise ValueError("Truncated hourly or options data")
    if any(len(data.get(key, [])) > 9000 for key in ("hourly_days", "defi_history")):
        raise ValueError("Truncated Quant data")
    for row in data.get("hourly_days", []):
        if "net_by_hour" in row:
            values = row["net_by_hour"]
            if len(values) != 24 or any(v is not None and not isfinite(v) for v in values):
                raise ValueError("Invalid hourly profile")
    for key, columns in {"bars": ("symbol", "day"), "assets": ("symbol",),
                         "hourly_days": ("symbol", "day"), "defi_history": ("symbol", "day"),
                         "flow": ("symbol", "bar_ts"), "hourly_bars": ("symbol", "bar_ts"),
                         "options": ("currency", "expiry", "strike", "side"),
                         "defi": ("symbol", "day"), "baseline": ("symbol",),
                         "sectors": ("sector",), "matrix": ("sector_a", "sector_b")}.items():
        keys = [tuple(row[c] for c in columns) for row in data.get(key, [])]
        if any(None in k for k in keys) or len(set(keys)) != len(keys):
            raise ValueError("Missing or duplicate key")
    end = max(row["day"] for row in data["bars"])
    if any(row["day"] != end for key in ("assets", "sectors", "matrix") for row in data[key]):
        raise ValueError("Mixed daily releases")
    if any(row["snapshot"] and row["snapshot"] > end for row in data["assets"]):
        raise ValueError("Future fundamental in screener")
    if data["quality"][0]["last_day"] != end:
        raise ValueError("Mismatched reconciliation window")
    return True
