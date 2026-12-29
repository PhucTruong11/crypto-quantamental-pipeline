"""Bounded local Bronze reconciliation; hashes exclude receipt/run metadata."""
import hashlib
import json
import sqlite3
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pyarrow.parquet as pq

from src.common.lake_writer import atomic_write, json_bytes


def partition_rows(path):
    # Decode the full file for integrity, but discard receipt metadata before Python conversion.
    table = pq.ParquetFile(path).read()
    columns = [name for name in table.column_names if not name.startswith("_")]
    for row in table.select(columns).to_pylist():
        yield row, json_bytes(row) + b"\n"


def scan_dataset(paths):
    counts, latest, partitions = Counter(), {}, {}
    wrong = duplicates = 0
    digest = hashlib.sha256()
    # Temporary sort preserves the original global key order across day partitions.
    # Only one Parquet partition needs Python row objects at a time.
    with closing(sqlite3.connect("")) as db:
        db.execute("CREATE TABLE audit(symbol TEXT, venue TEXT, interval TEXT, stamp TEXT, body BLOB)")
        for path in paths:
            batch = []
            partition = hashlib.sha256()
            for row, body in partition_rows(path):
                symbol = row["symbol"]
                if "bar_ts" in row:
                    ts = row["bar_ts"]
                    key = (symbol, row["venue"], row["interval"], ts.isoformat())
                else:
                    ts = datetime.combine(row["snapshot_dt"], datetime.min.time(), tzinfo=UTC)
                    key = (symbol, "", "", ts.isoformat())
                if None in key:
                    raise ValueError("NULL Bronze key")
                wrong += path.parent.name != f"dt={ts.date()}"
                counts[symbol] += 1
                latest[symbol] = max(ts, latest.get(symbol, ts))
                partition.update(body)
                batch.append((*key, body))
            partitions[path.parent.name] = partition.hexdigest()
            db.executemany("INSERT INTO audit VALUES (?,?,?,?,?)", batch)
        previous = None
        for row in db.execute("SELECT * FROM audit ORDER BY symbol,venue,interval,stamp,rowid"):
            duplicates += row[:4] == previous
            previous = row[:4]
            digest.update(row[4])
    summary = {"rows": sum(counts.values()), "symbols": dict(sorted(counts.items())),
               "duplicate_keys": duplicates, "wrong_partitions": wrong, "business_sha256": digest.hexdigest()}
    return summary, {s: ts.isoformat() for s, ts in latest.items()}, partitions


def invalid(summary):
    return not summary["rows"] or summary["duplicate_keys"] or summary["wrong_partitions"]


def read_cache(path):
    try:
        data = json.loads(path.read_bytes())
        if data["sha256"] == hashlib.sha256(json_bytes(data["datasets"])).hexdigest():
            return data["datasets"]
    except (FileNotFoundError, KeyError, TypeError, ValueError):
        pass
    return {}


def file_hash(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def file_hashes(paths):
    # Overlap bind-mount reads only. Keep the business digest in global key order.
    with ThreadPoolExecutor(max_workers=4) as pool:
        return {p.parent.name: digest for p, digest in zip(paths, pool.map(file_hash, paths), strict=True)}


def partition_hash(path):
    digest = hashlib.sha256()
    for _, body in partition_rows(path):
        digest.update(body)
    return digest.hexdigest()


def bronze_partitions(root):
    for dataset in sorted((root / "bronze").glob("*")):
        if dataset.is_dir():
            yield dataset, [day / "part-0.parquet" for day in sorted(dataset.glob("dt=*")) if day.is_dir()]


def verify_audit(root):
    """Verify the locked writer's audit against all current files, without updating it."""
    previous = read_cache(root / ".bronze-audit-v1.json")
    if not previous:
        raise ValueError("Missing or invalid Bronze audit cache")
    result = {}
    for dataset, paths in bronze_partitions(root):
        if dataset.name not in previous:
            raise ValueError(f"Unaudited dataset: {dataset.name}")
        old = previous[dataset.name]
        if not paths or old["files"] != file_hashes(paths):
            raise ValueError(f"Bronze partitions changed after ingestion: {dataset.name}")
        result[dataset.name] = old["summary"]
    if result.keys() != previous.keys():
        raise ValueError("Missing audited Bronze dataset")
    return result


def audit_lake(root, *, reuse=False, stats=None, latest=None):
    # Only the locked writer opts into reuse. Standalone audit always reads Bronze.
    cache = root / ".bronze-audit-v1.json"
    previous = read_cache(cache) if reuse else {}
    current, result = {}, {}
    reused = scanned = 0
    for dataset, paths in bronze_partitions(root):
        files = file_hashes(paths) if reuse else {}
        old = previous.get(dataset.name)
        if old and old["files"].keys() - files.keys():
            raise ValueError(f"Missing audited Bronze partition: {dataset.name}")
        # A newer receipt changes the file but may leave every business row identical.
        # Never combine per-day hashes to approximate the globally ordered SHA-256.
        same_days = old and old["files"].keys() == files.keys()
        changed = [p for p in paths if old["files"][p.parent.name] != files[p.parent.name]] if same_days else []
        if same_days and all(partition_hash(p) == old["partitions"][p.parent.name] for p in changed):
            summary, times, partitions = old["summary"], old["latest"], old["partitions"]
            reused += len(paths) - len(changed)
            scanned += len(changed)
        else:
            summary, times, partitions = scan_dataset(paths)
            scanned += len(paths)
        result[dataset.name] = summary
        if latest is not None:
            latest[dataset.name] = times
        if reuse and not invalid(summary):
            current[dataset.name] = {"files": files, "partitions": partitions, "summary": summary, "latest": times}
    if previous.keys() - result.keys():
        raise ValueError("Missing audited Bronze dataset")
    if reuse and len(current) == len(result) and current != previous:
        atomic_write(cache, json_bytes({"datasets": current, "sha256": hashlib.sha256(json_bytes(current)).hexdigest()}))
    if stats is not None:
        stats.update(reused_partitions=reused, scanned_partitions=scanned)
    return result


def freshness(latest, now):
    result = {}
    for dataset, times in latest.items():
        step = timedelta(hours=1) if dataset.endswith("_1h") else timedelta(days=1)
        target = now.replace(minute=0, second=0, microsecond=0)
        if step.days:
            target = target.replace(hour=0)
        if dataset != "defillama_daily":
            target -= step  # candles use open time, snapshots use receipt date
        result[dataset] = {s: {"latest_utc": ts, "lag_intervals": max(0, (target - datetime.fromisoformat(ts)) // step)}
                           for s, ts in times.items()}
    return result
