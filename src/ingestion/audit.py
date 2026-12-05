"""Bounded local Bronze reconciliation; hashes exclude receipt/run metadata."""
import hashlib
from collections import Counter

import pyarrow.parquet as pq

from src.common.lake_writer import business_values, json_bytes


def audit_lake(root):
    result = {}
    for dataset in sorted((root / "bronze").glob("*")):
        rows, wrong_partition = [], 0
        for path in sorted(dataset.glob("dt=*/part-0.parquet")):
            for row in pq.ParquetFile(path).read().to_pylist():
                day = row["bar_ts"].date() if "bar_ts" in row else row["snapshot_dt"]
                wrong_partition += path.parent.name != f"dt={day}"
                rows.append(row)
        key_fields = ("symbol", "venue", "interval", "bar_ts") if rows and "bar_ts" in rows[0] else ("symbol", "snapshot_dt")
        def key(row):
            return tuple(row[k] for k in key_fields)
        keys = [key(r) for r in rows]
        digest = hashlib.sha256()
        for row in sorted(rows, key=key):
            digest.update(json_bytes(business_values(row)) + b"\n")
        result[dataset.name] = {"rows": len(rows), "symbols": dict(sorted(Counter(r["symbol"] for r in rows).items())),
            "duplicate_keys": len(keys) - len(set(keys)), "wrong_partitions": wrong_partition,
            "business_sha256": digest.hexdigest()}
    return result
