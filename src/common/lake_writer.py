"""Durable Raw envelopes and per-partition Bronze publication under the writer lock."""
import base64
import gzip
import hashlib
import json
import os
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import identifier


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                      default=str, allow_nan=False).encode("utf-8")


def business_values(row):
    return {k: v for k, v in row.items() if not k.startswith("_")}


def atomic_write(path, body):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(prefix=".writing-", dir=path.parent)
    temp = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(body)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
        if os.name != "nt":
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        temp.unlink(missing_ok=True)


class LocalLakeWriter:
    def __init__(self, root):
        self.root = Path(root)

    def raw(self, source, dataset, body, metadata):
        identifier(source)
        identifier(dataset)
        day = metadata["received_at"][:10]
        digest = hashlib.sha256(body).hexdigest()
        if digest != metadata["body_sha256"]:
            raise ValueError("Raw body checksum mismatch")
        record = {"meta": metadata, "body_b64": base64.b64encode(body).decode("ascii")}
        path = self.root / "raw" / f"source={source}" / f"dataset={dataset}" / f"dt={day}" / (Path(metadata["file"]).stem + ".jsonl.gz")
        if path.exists():
            if self.read_raw(path) != (metadata, body):
                raise ValueError("Immutable Raw collision")
        else:
            atomic_write(path, gzip.compress(json_bytes(record) + b"\n"))
        # Archives captured on Windows must also replay inside Linux containers.
        return path.relative_to(self.root).as_posix()

    @staticmethod
    def read_raw(path):
        record = json.loads(gzip.decompress(Path(path).read_bytes()))
        body = base64.b64decode(record["body_b64"], validate=True)
        if hashlib.sha256(body).hexdigest() != record["meta"]["body_sha256"]:
            raise ValueError("Raw body checksum mismatch")
        return record["meta"], body

    def quarantine(self, dataset, run_id, rows):
        if rows:
            path = self.root / "_quarantine" / identifier(dataset) / f"{run_id}.jsonl.gz"
            atomic_write(path, gzip.compress(b"".join(json_bytes(row) + b"\n" for row in rows)))

    def merge(self, dataset, day, rows, schema, keys):
        identifier(dataset)
        path = self.root / "bronze" / dataset / f"dt={day}" / "part-0.parquet"
        old = pq.ParquetFile(path).read().to_pylist() if path.exists() else []
        merged = {tuple(r[k] for k in keys): r for r in old}
        if len(merged) != len(old):
            raise ValueError("Existing Bronze has duplicate keys")
        counts = defaultdict(Counter)
        for row in rows:
            stats = counts[row["symbol"]]
            key = tuple(row[k] for k in keys)
            previous = merged.get(key)
            if previous is not None and row["_ingested_at"] < previous["_ingested_at"]:
                stats["skipped"] += 1
                continue
            if previous is not None and business_values(previous) == business_values(row):
                if row["_ingested_at"] > previous["_ingested_at"]:
                    merged[key] = row
                    stats["metadata_refreshed"] += 1
                else:
                    stats["skipped"] += 1
                continue
            if previous is not None and row["_ingested_at"] == previous["_ingested_at"]:
                raise ValueError("Conflicting values at the same source receipt time")
            stats["inserted" if previous is None else "changed"] += 1
            merged[key] = row
        totals = {k: sum(c[k] for c in counts.values())
                  for k in ("inserted", "changed", "metadata_refreshed", "skipped")}
        if totals["inserted"] or totals["changed"] or totals["metadata_refreshed"]:
            table = pa.Table.from_pylist([merged[k] for k in sorted(merged)], schema=schema)
            sink = pa.BufferOutputStream()
            pq.write_table(table, sink, compression="zstd")
            atomic_write(path, sink.getvalue().to_pybytes())
        return {"rows_before": len(old), "rows_after": len(merged), **totals, "by_symbol": dict(counts)}
