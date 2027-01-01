"""Verify one observation against a frozen release, Silver, Bronze and Raw. Offline only."""
import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import re

import duckdb

from src.common.lake_writer import LocalLakeWriter
from src.ingestion.batch_runner import check_source
from src.ingestion.universe import build_snapshot
from src.ingestion.validator import fundamental_row, validate_candles
from src.load.wap import extract_scope_payload
from src.providers.market import DAY, HOUR, decode_payload

# dataset -> WAP scope, Serving relation, Silver, event key, metric and published metric.
ROUTES = {
    "binance_ohlcv_1h": ("hourly", "fact_price_1h", "stg_ohlcv_1h", "bar_ts", "close", "close"),
    "binance_ohlcv_1d": ("daily", "fact_price_daily", "stg_ohlcv_1d", "bar_ts", "close", "close"),
    "okx_ohlcv_1d": ("daily", "fact_price_daily", "stg_okx_ohlcv_1d", "bar_ts", "close", "okx_close"),
    "defillama_daily": ("daily", "fact_protocol_fundamental", "stg_protocol_fundamental",
                        "snapshot_dt", "tvl_usd", "tvl_usd"),
}


def verify_raw(lake, dataset, symbol, event, value, received, receipts):
    versions = {meta.get("universe_version") for meta, _ in receipts.values()}
    if len(versions) != 1 or not re.fullmatch(r"uv1_[a-f0-9]{64}", next(iter(versions)) or ""):
        raise ValueError("Missing or mixed Raw universe")
    version = versions.pop()
    path = (lake / "universe" / "versions" / f"{version}.json").resolve()
    if not path.is_relative_to(lake.resolve()):
        raise ValueError("Invalid universe reference")
    universe = json.loads(path.read_bytes())
    if build_snapshot(universe["assets"]) != universe or universe["version"] != version:
        raise ValueError("Invalid universe checksum")
    asset = next((a for a in universe["assets"] if a["symbol"] == symbol), None)
    if not asset:
        raise ValueError("Missing asset mapping")
    payloads = {}
    for key, (meta, body) in receipts.items():
        if meta["status"] != 200:
            raise ValueError("Rejected Raw response")
        check_source(meta["label"], meta["url"])
        payloads[key] = decode_payload(body, meta["url"])
    if dataset == "defillama_daily":
        if set(receipts) != {"protocols", "chains", "fees", "revenue"} or any(
            meta["label"] != f"defillama/{key}" for key, (meta, _) in receipts.items()
        ):
            raise ValueError("Invalid DeFiLlama snapshot")
        bulk = {k: v["protocols"] if isinstance(v, dict) else v for k, v in payloads.items()}
        row, _ = fundamental_row(asset, bulk, {k: v[0] for k, v in receipts.items()}, {})
        actual, at = row["tvl_usd"], row["snapshot_dt"]
    else:
        venue, _, interval = dataset.split("_")
        instrument = asset["binance_symbol" if venue == "binance" else "okx_inst_id"]
        meta = receipts[dataset][0]
        if not meta["label"].startswith(f"{venue}/{instrument}/{interval}/"):
            raise ValueError("Incorrect Raw instrument")
        payload = payloads[dataset]
        bars = payload if venue == "binance" else payload["data"]
        start = int(event.timestamp() * 1000)
        records = [(bar, meta) for bar in bars if int(bar[0]) == start]
        rows, rejected, _ = validate_candles(asset, venue, interval, records, start,
                                             start + (HOUR if interval == "1h" else DAY))
        if rejected or len(rows) != 1:
            raise ValueError("Missing or conflicting Raw candle")
        row = rows[0]
        actual, at = row["close"], row["bar_ts"]
    if at != event or actual != value or row["_ingested_at"] != received:
        raise ValueError("Raw observation mismatch")


def trace(lake, db, dataset, symbol, at, checksum):
    scope, table, silver, key, metric, published = ROUTES[dataset]
    if at.tzinfo is None:
        raise ValueError("Explicit UTC offset required")
    event = at.astimezone(UTC)
    if dataset == "defillama_daily":
        event = event.date()
    payload = extract_scope_payload(db, scope)
    if payload.checksum_sha256 != checksum:
        raise ValueError("Release checksum mismatch")
    output = payload.tables[table]
    cols = output.spec.columns
    selected = [row for row in output.rows if row[cols.index("symbol")] == symbol
                and row[cols.index(key)] == event]
    if len(selected) != 1:
        raise ValueError("Missing or ambiguous published observation")
    day = event if key == "snapshot_dt" else event.date()
    partition = lake / "bronze" / dataset / f"dt={day}" / "part-0.parquet"
    if not partition.resolve().is_relative_to(lake.resolve()):
        raise ValueError("Invalid Bronze reference")
    with duckdb.connect(str(db), read_only=True, config={"threads": 1}) as conn:
        conn.execute("SET TimeZone='UTC'")
        query = f"SELECT {metric}, _run_id, _body_sha256, _raw_file, _ingested_at FROM "
        where = f" WHERE symbol=? AND {key}=? LIMIT 2"
        staged = conn.execute(query + f"main_silver.{silver}" + where, [symbol, event]).fetchall()
        bronze = conn.execute(query + "read_parquet(?)" + where, [str(partition), symbol, event]).fetchall()
    if len(staged) != 1 or staged != bronze or staged[0][0] != selected[0][cols.index(published)]:
        raise ValueError("Bronze/Silver/Gold observation mismatch")
    _, run, hashes, files, received = staged[0]
    if key == "snapshot_dt":
        hashes, files = json.loads(hashes), json.loads(files)
    else:
        hashes, files = {dataset: hashes}, {dataset: files}
    if not files or files.keys() != hashes.keys():
        raise ValueError("Missing Raw references")
    receipts = {}
    for source, relative in files.items():
        raw = (lake / relative).resolve()
        if not raw.is_relative_to((lake / "raw").resolve()):
            raise ValueError("Invalid Raw reference")
        meta, body = LocalLakeWriter.read_raw(raw)
        if meta["run_id"] != run or meta["body_sha256"] != hashes[source]:
            raise ValueError("Raw provenance mismatch")
        receipts[source] = (meta | {"business_raw_file": relative}, body)
    verify_raw(lake, dataset, symbol, event, staged[0][0], received, receipts)
    return dict(dataset=dataset, symbol=symbol, event=event.isoformat(), scope=scope,
                release_checksum=checksum, table=table, field=published, run_id=run,
                received=received.isoformat(), raw_checksums=hashes)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--lake", required=True, type=Path)
    cli.add_argument("--db", required=True, type=Path)
    cli.add_argument("--dataset", required=True, choices=ROUTES)
    cli.add_argument("--symbol", required=True)
    cli.add_argument("--at", required=True, type=datetime.fromisoformat)
    cli.add_argument("--checksum", required=True)
    print(json.dumps(trace(**vars(cli.parse_args()))))
