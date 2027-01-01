"""One immutable BTC + ETH snapshot per real UTC hour, outside Binance WAP."""
import argparse
import gzip
import json
import os
import subprocess
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from dashboard.options import fetch_books, normalize
from src.common.config import ROOT
from src.common.lake_writer import json_bytes
from src.common.lock import project_write_lock
from src.load.wap import connect

FIELDS = ("currency", "expiry", "strike", "side", "as_of", "oi", "iv", "underlying")
HOUR = timedelta(hours=1)


def validate_books(books, slot, captured):
    rows = []
    for currency in ("BTC", "ETH"):
        chain = normalize(currency, books[currency])
        if {r["side"] for r in chain} != {"C", "P"} or not any(r["oi"] is not None for r in chain):
            raise ValueError("Incomplete option book")
        rows.extend(chain)
    times = [r["as_of"] for r in rows]
    if not (slot <= captured < slot + HOUR and slot <= min(times) <= max(times) < slot + HOUR
            and max(times) - min(times) <= timedelta(seconds=60)
            and captured - timedelta(minutes=5) <= min(times)
            and max(times) <= captured + timedelta(seconds=30)):
        raise ValueError("Stale or inconsistent Deribit snapshot")
    return rows


def build_gold(folder):
    # A private, disposable catalog keeps options out of the shared DuckDB writer lock.
    with TemporaryDirectory() as work:
        db = Path(work) / "options.duckdb"
        project = ROOT / "dbt"
        env = dict(os.environ, DUCKDB_PATH=str(db), DBT_TARGET_PATH=str(Path(work) / "target"),
                   DBT_LOG_PATH=str(Path(work) / "logs"), DBT_SEND_ANONYMOUS_USAGE_STATS="false")
        subprocess.run([
            "dbt", "run", "--project-dir", str(project), "--profiles-dir", str(project),
            "--select", "+fact_deribit_options", "--vars",
            json.dumps({"lake_root": work, "deribit_file": (folder / "bronze.parquet").resolve().as_posix()}),
        ], env=env, check=True, timeout=120)
        with duckdb.connect(str(db), read_only=True, config={"threads": 1}) as conn:
            return conn.sql("select * from main_gold.fact_deribit_options").to_arrow_table()


def reconcile(rows, table):
    def keys(records):
        return sorted(tuple(r[k] for k in FIELDS) for r in records)
    if keys(rows) != keys(table.to_pylist()):
        raise ValueError("Deribit Raw/Gold reconciliation failed")


def capture(root, slot):
    folder = root / slot.strftime("%Y%m%d%H")
    if not folder.exists():
        books = fetch_books()
        captured = datetime.now(UTC)
        rows = validate_books(books, slot, captured)
        with TemporaryDirectory(dir=root) as work:
            draft = Path(work) / "snapshot"
            draft.mkdir()
            raw = gzip.compress(json_bytes({"captured": captured.isoformat(), "books": books}))
            (draft / "raw.json.gz").write_bytes(raw)
            (draft / "sha256").write_text(sha256(raw).hexdigest(), encoding="ascii")
            pq.write_table(pa.Table.from_pylist(rows), draft / "bronze.parquet")
            gold = build_gold(draft)
            reconcile(rows, gold)
            pq.write_table(gold, draft / "gold.parquet")
            draft.rename(folder)
    # A retry after a database failure must reuse the exact observation.
    raw = (folder / "raw.json.gz").read_bytes()
    if sha256(raw).hexdigest() != (folder / "sha256").read_text(encoding="ascii"):
        raise ValueError("Corrupt Deribit snapshot")
    payload = json.loads(gzip.decompress(raw))
    rows = validate_books(payload["books"], slot, datetime.fromisoformat(payload["captured"]))
    gold = pq.ParquetFile(folder / "gold.parquet").read()
    reconcile(rows, gold)
    return [tuple(r[k] for k in FIELDS) for r in gold.to_pylist()]


def publish(conn, slot, rows):
    with conn.transaction():
        conn.execute("SET LOCAL lock_timeout = '5s'")
        conn.execute("LOCK TABLE state.deribit_current IN SHARE ROW EXCLUSIVE MODE")
        previous = conn.execute("SELECT max(snapshot_hour) FROM state.deribit_current").fetchone()[0]
        if previous and previous > slot:
            return "older_slot"
        if previous != slot:
            conn.execute("DELETE FROM state.deribit_current")
            with conn.cursor().copy("COPY state.deribit_current "
                                    "(snapshot_hour,currency,expiry,strike,side,as_of,oi,iv,underlying) "
                                    "FROM STDIN") as stream:
                for row in rows:
                    stream.write_row((slot, *row))
        actual = conn.execute("SELECT currency,expiry,strike,side,as_of,oi,iv,underlying "
                              "FROM serving.option_chain WHERE snapshot_hour=%s", (slot,)).fetchall()
        if not rows or sorted(actual) != sorted(rows):
            raise ValueError("Deribit Serving reconciliation failed")
        return "already_published" if previous == slot else "published"


def prune(root, slot):
    for folder in root.iterdir():
        if folder.name.isdigit() and len(folder.name) == 10 and folder.is_dir() and not folder.is_symlink():
            if folder.name <= (slot - timedelta(days=90)).strftime("%Y%m%d%H"):
                for name in ("raw.json.gz", "sha256", "bronze.parquet", "gold.parquet"):
                    (folder / name).unlink(missing_ok=True)
                folder.rmdir()


def run(lake, slot):
    if slot != datetime.now(UTC).replace(minute=0, second=0, microsecond=0):
        return "skip_noncurrent_slot"
    root = lake / "deribit_options"
    with project_write_lock(lake):
        root.mkdir(exist_ok=True)
        try:
            rows = capture(root, slot)
        except (httpx.HTTPError, KeyError, TypeError, ValueError, OverflowError) as exc:
            # Never replace a good chain with an incomplete or stale response.
            print(f"WARNING Deribit snapshot rejected ({type(exc).__name__}), previous snapshot retained")
            return "unavailable"
        with connect("owner") as conn:
            result = publish(conn, slot, rows)
        if result != "older_slot":
            prune(root, slot)
        print(f"Deribit slot={slot.isoformat()} contracts={len(rows)}")
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slot", required=True)
    args = parser.parse_args(argv)
    result = run(Path("/data/lake"), datetime.fromisoformat(args.slot))
    print(result)
    # Preserve last good snapshot, but let the Airflow retry policy see a failed capture.
    if result == "unavailable":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
