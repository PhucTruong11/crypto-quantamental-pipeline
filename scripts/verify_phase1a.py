"""Independent read-only acceptance of the bounded Phase 1A live evidence."""
import argparse
import base64
import gzip
import hashlib
import json
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, getcontext
from pathlib import Path

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import duckdb

from src.ingestion.state_store import connect


def verify(root):
    getcontext().prec = 76
    initial = json.loads((root / "lake/acceptance/initial.json").read_text())
    rerun = json.loads((root / "lake/acceptance/rerun.json").read_text())
    replay = json.loads((root / "replay/acceptance/replay.json").read_text())
    old = json.loads((root / "lake/acceptance/old-replay.json").read_text())
    assert all(r["status"] == "completed" and not r["errors"] for r in [initial, rerun, replay, old])
    assert initial["audit"] == rerun["audit"] == replay["audit"] == old["audit"]
    assert replay["source_api_requests"] == old["source_api_requests"] == 0
    assert all(t["watermark_before"] == t.get("watermark_after") for t in rerun["tasks"] + old["tasks"])
    archive = root / "lake/.runs" / initial["run_id"]
    manifest = [json.loads(line) for line in (archive / "manifest.jsonl").read_text().splitlines()]
    for record in manifest:
        envelope = json.loads(gzip.decompress((root / "lake" / record["business_raw_file"]).read_bytes()))
        body = base64.b64decode(envelope["body_b64"], validate=True)
        assert hashlib.sha256(body).hexdigest() == record["body_sha256"] == envelope["meta"]["body_sha256"]
        assert len(body) == record["decoded_bytes"]
    independent = {}
    with duckdb.connect(":memory:") as connection:
        connection.execute("SET threads=1")
        for dataset, expected in initial["audit"].items():
            path = str(root / "lake/bronze" / dataset / "dt=*/part-0.parquet")
            candle = dataset != "defillama_daily"
            cursor = connection.execute("SELECT * FROM read_parquet(?)", [path])
            fields = [c[0] for c in cursor.description]
            seen, rows, exact_values = set(), 0, 0
            while batch := cursor.fetchmany(1000):
                for values in batch:
                    r = dict(zip(fields, values, strict=True))
                    key = (r["symbol"], r["venue"], r["interval"], r["bar_ts"]) if candle else (r["symbol"], r["snapshot_dt"])
                    assert key not in seen
                    seen.add(key)
                    day = r["bar_ts"].date() if candle else r["snapshot_dt"]
                    assert str(r["dt"])[:10] == str(day)
                    if candle:
                        raw = json.loads(r["raw_fields_json"], parse_float=Decimal)
                        pairs = {"open": 1, "high": 2, "low": 3, "close": 4, "volume": 5, "quote_asset_volume": 7}
                        pairs |= {"taker_buy_base_vol": 9, "taker_buy_quote_vol": 10} if r["venue"] == "binance" else {"volume_ccy": 6}
                        for field, index in pairs.items():
                            assert r[field] == Decimal(str(raw[index])), (dataset, key, field)
                            exact_values += 1
                        if r["venue"] == "binance":
                            assert r["number_of_trades"] == raw[8]
                        else:
                            assert r["number_of_trades"] is None and r["taker_buy_quote_vol"] is None
                    else:
                        for field, metric in json.loads(r["metrics_json"]).items():
                            assert r[field] == (Decimal(metric["value"]) if metric["value"] is not None else None)
                            exact_values += metric["value"] is not None
                    rows += 1
            assert rows == expected["rows"], (dataset, rows)
            independent[dataset] = {"rows": rows, "duplicate_keys": 0, "wrong_partitions": 0, "exact_numeric_values": exact_values}
    with connect("owner") as connection:
        marks = dict(((s, d), ts) for s, d, ts in connection.execute("SELECT symbol,dataset,last_bar_ts FROM state.p1a50_ingestion_watermark").fetchall())
        copies = dict(((s, d), ts) for s, d, ts in connection.execute("SELECT symbol,dataset,last_bar_ts FROM state.p1areplay_ingestion_watermark").fetchall())
        expected_marks = {(t["symbol"], t["dataset"]): datetime.fromisoformat(t["watermark_after"])
                          for t in initial["tasks"] if t["status"] == "ok"}
        assert marks == copies == expected_marks
        assert len(marks) == 197
        snapshot_counts = connection.execute("SELECT status,count(*) FROM state.p1a50_ingestion_task_state WHERE run_id=%s GROUP BY status", (old["run_id"],)).fetchall()
        assert dict(snapshot_counts) == {"ok": 197, "not_configured": 3}
    faults = {}
    for name in ["before-bronze", "before-commit"]:
        folder = root / f"fault-{name}"
        recovered = json.loads((folder / "recovery.json").read_text())
        assert recovered["status"] == "completed"
        task = recovered["tasks"][0]
        assert task["watermark_before"] is None and task["watermark_after"] is not None
        assert recovered["audit"]["binance_ohlcv_1h"]["rows"] == 4
        previous_rows = sum(p["rows_before"] for p in recovered["partition_merges"]["binance_ohlcv_1h"])
        assert previous_rows == (0 if name == "before-bronze" else 4)
        assert any(json.loads(p.read_text())["status"] == "failed" for p in (folder / "reports").glob("*.json"))
        faults[name] = {"prior_watermark_was_null": True, "persisted_rows_after_fault": previous_rows, "recovered_rows": 4}
    return {"status": "passed", "symbols": 50, "independent_duckdb": independent,
        "raw_checksums": len(manifest), "http_status_counts": dict(Counter(r["status"] for r in manifest)),
        "received_from": min(r["received_at"] for r in manifest), "received_to": max(r["received_at"] for r in manifest),
        "decoded_bytes": sum(r["decoded_bytes"] for r in manifest),
        "all_four_audits_match": True, "watermark_count": len(marks), "watermarks_unchanged_on_rerun_and_old_replay": True,
        "replay_api_requests": 0, "fault_recovery": faults, "source_quality": initial["source_quality"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = verify(args.root)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
