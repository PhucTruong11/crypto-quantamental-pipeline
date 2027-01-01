"""Report the entire current Serving window per symbol. No lake or owner access."""

import argparse
import json
from pathlib import Path

from infra.runtime.db import connect

# Only fixed identifiers enter SQL. OKX is reconciled against Binance trading dates.
SOURCES = (
    ("binance_ohlcv_1h", "fact_price_1h", "bar_ts", "true", 3600),
    ("flow", "feature_orderflow_1h", "bar_ts", "not is_missing", 3600),
    ("binance_ohlcv_1d", "fact_price_daily", "bar_date", "true", 86400),
    ("okx_ohlcv_1d", "fact_price_daily", "bar_date", "okx_close is not null", 86400),
    ("defillama_daily", "fact_protocol_fundamental", "snapshot_dt", "true", 86400),
    ("defillama_history", "fact_defillama_history", "metric_date", "true", 86400),
)


def compare(before, after):
    """Only common event keys can prove a revision. Expired slots are not corrections."""
    for name, group in after["series"].items():
        previous = before["series"][name]["symbols"]
        for symbol, row in group["symbols"].items():
            if symbol not in previous:
                continue
            old, new = previous[symbol]["fingerprints"], row["fingerprints"]
            common = old.keys() & new.keys()
            yield dict(
                dataset=name,
                symbol=symbol,
                compared=len(common),
                changed=sorted(k for k in common if old[k] != new[k]),
            )


def coverage(cur, fingerprints=False):
    cur.execute("SELECT symbol FROM serving.screener_score WHERE is_active LIMIT 101")
    symbols = {r[0] for r in cur}
    if not 0 < len(symbols) <= 100:
        raise ValueError("Unexpected active universe")
    cur.execute(
        "SELECT dataset,symbol FROM serving.pipeline_health WHERE run_status='NOT_CONFIGURED'"
    )
    excluded = set(cur)
    result = {}
    for name, table, stamp, valid, step in SOURCES:
        # Distinct event slots, including gaps before/after a symbol within the shared window.
        ingest = "null::timestamptz" if name == "okx_ohlcv_1d" else "_ingested_at"
        # Skip ingestion clocks and avoid attributing a change in OKX to Binance.
        values = {
            "okx_ohlcv_1d": "to_jsonb(okx_close)",
            "binance_ohlcv_1d": "to_jsonb(t) - ARRAY['_ingested_at','okx_close','okx_close_diff_pct','has_okx_reconciliation']",
        }.get(name, "to_jsonb(t) - '_ingested_at'")
        digest = (
            f"min(encode(sha256(convert_to(({values})::text,'UTF8')),'hex'))"
            if fingerprints
            else "NULL"
        )
        hashes = "json_object_agg(ts::text, digest)" if fingerprints else "NULL"
        cur.execute(f"""
            WITH slots AS (
              SELECT symbol, {stamp}::timestamptz AS ts, count(*) AS n, max({ingest}) AS received,
                     {digest} AS digest
              FROM serving.{table} t WHERE {valid} GROUP BY 1,2 LIMIT 100001
            ), ordered AS (
              SELECT *,lag(ts) OVER (PARTITION BY symbol ORDER BY ts) AS prev FROM slots
            )
            SELECT symbol,min(ts),max(ts),count(*),sum(n-1),
                   min(prev) FILTER (WHERE ts-prev > interval '{step} seconds'),
                   count(*) FILTER (WHERE received > ts + interval '{step + 86400} seconds'),
                   count(*) FILTER (WHERE mod(extract(epoch from ts), {step}) <> 0), {hashes}
            FROM ordered GROUP BY symbol LIMIT 101
        """)
        rows = {row[0]: row[1:] for row in cur}
        if sum(r[2] for r in rows.values()) > 100000:
            raise ValueError(f"Too many slots: {name}")
        if (not rows and name != "okx_ohlcv_1d") or len(rows) > 100:
            raise ValueError(f"Invalid window: {name}")
        bounds = result.get(
            {"okx_ohlcv_1d": "binance_ohlcv_1d", "flow": "binance_ohlcv_1h"}.get(name)
        )
        start = bounds["start"] if bounds else min(r[0] for r in rows.values())
        end = bounds["end"] if bounds else max(r[1] for r in rows.values())
        expected = 1 + int((end - start).total_seconds() // step)
        if bounds and any(r[0] < start or r[1] > end for r in rows.values()):
            raise ValueError(f"Outside reference window: {name}")
        stats = {}
        for symbol in sorted(symbols | rows.keys()):
            first, last, count, duplicates, prev, delayed, off_grid, keys = rows.get(
                symbol, (None, None, 0, 0, None, 0, 0, None)
            )
            disabled = (name, symbol) in excluded
            stats[symbol] = dict(
                first=first,
                last=last,
                slots=count,
                duplicates=int(duplicates),
                missing=None if disabled else expected - count,
                off_grid=off_grid,
                first_internal_gap_after=prev,
                not_configured=disabled,
                received_over_day_late=None if name == "okx_ohlcv_1d" else delayed,
            )
            if fingerprints:
                if duplicates:
                    raise ValueError("Cannot compare non-unique slots")
                stats[symbol]["fingerprints"] = keys or {}
        result[name] = dict(
            start=start, end=end, step_seconds=step, expected=expected, symbols=stats
        )
    cur.execute("""SELECT currency,min(snapshot_hour),max(snapshot_hour),count(*),
                count(*)-count(distinct (expiry,strike,side)) FROM serving.option_chain GROUP BY currency""")
    options = {
        k: dict(first=a, last=b, contracts=n, duplicates=d) for k, a, b, n, d in cur
    }
    if (
        set(options) != {"BTC", "ETH"}
        or len({x[k] for x in options.values() for k in ("first", "last")}) != 1
    ):
        raise ValueError("Missing or mixed Deribit slots")
    return dict(series=result, options=options)


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fingerprints", action="store_true")
    mode.add_argument("--compare", type=Path, nargs=2)
    args = parser.parse_args()
    if args.compare:
        reports = [
            json.loads(path.read_text(encoding="utf-8")) for path in args.compare
        ]
        print(json.dumps(list(compare(*reports))))
        return
    with connect("reader") as db, db.transaction(), db.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("SET LOCAL statement_timeout='10s'")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        print(json.dumps(coverage(cur, args.fingerprints), default=str))


if __name__ == "__main__":
    main()
