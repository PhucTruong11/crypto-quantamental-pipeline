"""Offline BTCUSDT 1H audit. Only --fetch may contact Binance. No Serving writes."""
import argparse
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import hashlib
import json
import math
import statistics
import os
from pathlib import Path
import subprocess
import tempfile

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import ROOT
from src.common.lake_writer import atomic_write, json_bytes
from src.common.lock import project_write_lock
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA
from src.ingestion.validator import validate_candles
from src.providers.market import Capture, ReplayCapture, fetch_candles

START, END = 1704067200000, 1798761600000
STEP = 3600000
HOME = ROOT / ".local/ml/btc-2024-26"


def load_raw(root):
    archive = ReplayCapture(root)
    records = []
    for label, rec in archive.records.items():
        if not label.startswith("binance/BTCUSDT/1h/"):
            raise ValueError("Unexpected instrument")
        rec = dict(rec, run_id=root.name, business_raw_file=rec["file"])
        records.extend((r, rec) for r in archive.get(label, rec["url"]))
    if [int(r[0]) for r, _ in records] != list(range(START, END, STEP)):
        raise ValueError("Raw slots incomplete, reordered or duplicated")
    rows, rejected, profile = validate_candles(
        {"symbol": "BTC"}, "binance", "1h", records, START, END
    )
    if rejected or len(rows) != len(records) or profile["publication_status"] != "ok":
        raise ValueError("Raw validation failed")
    for row, (raw, _) in zip(rows, records, strict=True):
        values = [row[k] for k in ("open", "high", "low", "close", "volume",
                                  "quote_asset_volume", "taker_buy_base_vol", "taker_buy_quote_vol")]
        if (values != [Decimal(raw[i]) for i in (1, 2, 3, 4, 5, 7, 9, 10)]
                or row["number_of_trades"] != raw[8]
                or row["bar_ts"] != datetime.fromtimestamp(raw[0] / 1000, UTC)):
            raise ValueError("Raw business value changed")
    return sorted(rows, key=lambda r: r["bar_ts"])


def build(root, rows, work):
    bronze = work / "bronze/binance_ohlcv_1h"
    table = pa.Table.from_pylist(rows, schema=CANDLE_ARROW_SCHEMA)
    for i in range(0, len(rows), 24):
        folder = bronze / f"dt={rows[i]['bar_ts'].date()}"
        folder.mkdir(parents=True)
        pq.write_table(table.slice(i, 24), folder / "part-0.parquet", compression="zstd")
    db = work / "research.duckdb"
    subprocess.run([
        "dbt", "build", "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt"),
        "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
        "--select", "+feature_orderflow_1h", "--vars", json.dumps({
            "lake_root": work.as_posix(), "as_of_utc": "2027-01-01T00:00:00+00:00",
        }),
    ], check=True, timeout=300, env=dict(os.environ, DUCKDB_PATH=str(db),
                                        DBT_SEND_ANONYMOUS_USAGE_STATS="false"))
    with duckdb.connect(str(db), config={"threads": 1}) as con:
        con.execute("SET TimeZone='UTC'")
        con.register("expected_raw", table)
        result = reconcile(con)
        historical = con.sql(HISTORY).to_arrow_table()
        result.update(summarize(historical, rows))
        label_cols = ["entry_at_utc", "exit_at_utc", "entry_price", "exit_price",
                      "target_return_24h", "label_available_at"]
        write_table(root / "research_historical.parquet", historical.drop(label_cols))
        write_table(root / "labels.parquet", historical.select(historical.column_names[:4] + label_cols))
        write_table(root / "bronze.parquet", table)
        return result


def reconcile(con):
    n = con.execute("select count(*) from expected_raw").fetchone()[0]
    for relation in ("main_bronze.brz_ohlcv_1h", "main_silver.stg_ohlcv_1h",
                     "main_gold.fact_price_1h", "main_gold.feature_orderflow_1h"):
        if relation.endswith("feature_orderflow_1h"):
            cols = "symbol, bar_ts, quote_asset_volume, number_of_trades, _ingested_at"
            left = cols + ", quote_asset_volume - taker_buy_quote_vol"
            right = cols + ", taker_sell_quote_vol"
        else:
            left = right = ("symbol,bar_ts,close_time,open,high,low,close,volume,"
                            "quote_asset_volume,number_of_trades,_ingested_at")
            if "main_gold" not in relation:
                left = right = left + ",venue,interval,taker_buy_quote_vol,taker_buy_base_vol,_body_sha256"
        delta = con.execute(f"""
            with a as (select {left} from expected_raw), b as (select {right} from {relation})
            select count(*) from ((from a except all from b) union all (from b except all from a))
        """).fetchall()[0][0]
        if delta:
            raise ValueError(f"{relation}: {delta} unmatched rows")
    return {"candles": n, "layer_differences": 0}


HISTORY = """
with bars as (
 select p.bar_ts, p.open, p.close, p.quote_asset_volume q,
        p.quote_asset_volume-f.taker_sell_quote_vol buy,
        p.close/nullif(lag(p.close) over(order by p.bar_ts),0)-1 r
 from main_gold.fact_price_1h p join main_gold.feature_orderflow_1h f using(symbol,bar_ts)
), features as (
 select bar_ts, r ret_1h, close/lag(close,4) over w-1 ret_4h,
        close/lag(close,24) over w-1 ret_24h, stddev_samp(r) over w volatility_24h,
        sum(q) over w quote_volume_24h, sum(buy) over w/nullif(sum(q) over w,0) taker_buy_share_24h,
        count(buy) over w flow_count
 from bars window w as (order by bar_ts rows between 23 preceding and current row)
)
select 'binance' venue, 'BTC' symbol, f.bar_ts+interval '75 minutes' decision_at_utc,
       'btc_v1' feature_version, f.* exclude(bar_ts),
       x.bar_ts entry_at_utc, y.bar_ts exit_at_utc, x.open entry_price, y.open exit_price,
       NULL::timestamptz label_available_at,
       y.open/nullif(x.open,0)-1 target_return_24h
from features f
left join bars x on x.bar_ts=f.bar_ts+interval '2 hours'
left join bars y on y.bar_ts=f.bar_ts+interval '26 hours'
where hour(f.bar_ts)=0 order by f.bar_ts
"""


def summarize(table, rows):
    """Recompute from validated source decimals independently of the dbt/SQL windows."""
    days = table.to_pylist()
    if len(days) * 24 != len(rows):
        raise ValueError("Incomplete decision calendar")
    valid = []
    timely = 0
    for day, sample in enumerate(days):
        i = day * 24
        decision = rows[i]["bar_ts"] + timedelta(minutes=75)
        if sample["decision_at_utc"] != decision:
            raise ValueError("Decision clock drift")
        if i < 24 or i + 26 >= len(rows):
            continue
        window = rows[i-24:i+1]
        prices = [r["close"] for r in window]
        q = sum(r["quote_asset_volume"] for r in window[1:])
        buy = sum(r["taker_buy_quote_vol"] for r in window[1:])
        if not q or sample["flow_count"] != 24 or not 0 <= buy <= q:
            continue
        expected = {f"ret_{k}h": prices[-1] / prices[-1-k] - 1 for k in (1, 4, 24)}
        expected.update(
            volatility_24h=statistics.stdev([b / a - 1 for a, b in zip(prices[:-1], prices[1:], strict=True)]),
            quote_volume_24h=q, taker_buy_share_24h=buy / q,
            target_return_24h=rows[i+26]["open"] / rows[i+2]["open"] - 1,
        )
        for key, value in expected.items():
            if not math.isclose(sample[key], value, rel_tol=1e-12, abs_tol=1e-12):
                raise ValueError(f"Independent check failed for {key} at {decision}")
        valid.append(decision)
        if max(r["_ingested_at"] for r in window) <= decision:
            timely += 1
    return {
        "days": len(days), "historical_pairs": len(valid),
        "first": str(valid[0]) if valid else None, "last": str(valid[-1]) if valid else None,
        "retrospective_ready": len(valid) >= 332 and len(valid) == len(days)-2,
        "raw_received_by_decision": timely,
        "verified_at_decision": 0 if timely == 0 else None,
        "evidence": "Backfill only. Publication times require serving.research_point_in_time.",
        "production_ready": False,
    }


def write_table(path, table):
    buf = pa.BufferOutputStream()
    pq.write_table(table, buf, compression="zstd")
    atomic_write(path, buf.getvalue().to_pybytes())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    with project_write_lock(HOME):
        if args.fetch:
            if (HOME / "manifest.jsonl").exists():
                raise ValueError("Archive already present. Replay without --fetch.")
            with httpx.Client(timeout=30) as client:
                fetch_candles(Capture(HOME, client), "binance", "BTCUSDT", "1h", START, END)
        previous = HOME / "readiness.json"
        if previous.exists():
            digest = hashlib.sha256((HOME / "manifest.jsonl").read_bytes()).hexdigest()
            if digest != json.loads(previous.read_bytes())["sha256"]["manifest.jsonl"]:
                raise ValueError("Archive manifest changed since last audit")
        with tempfile.TemporaryDirectory(dir=HOME) as tmp:
            report = build(HOME, load_raw(HOME), Path(tmp))
        report["sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                            for p in [HOME / "manifest.jsonl", HOME / "bronze.parquet",
                                      HOME / "research_historical.parquet", HOME / "labels.parquet"]}
        report["bytes"] = {p.name: p.stat().st_size for p in HOME.glob("*.parquet")}
        report["bytes"]["raw"] = sum(p.stat().st_size for p in (HOME / "raw").glob("*.gz"))
        atomic_write(HOME / "readiness.json", json_bytes(report))
        print(json.dumps(report))


if __name__ == "__main__":
    main()
