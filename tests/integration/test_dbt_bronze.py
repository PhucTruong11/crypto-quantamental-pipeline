import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.common.lake_writer import business_values, json_bytes
from src.ingestion.audit import partition_rows
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA, METRICS

REPO = Path(__file__).resolve().parents[2]
CANDLES = {"binance_ohlcv_1h": "brz_ohlcv_1h", "binance_ohlcv_1d": "brz_ohlcv_1d", "okx_ohlcv_1d": "brz_okx_ohlcv_1d"}


def project_and_lake(tmp_path, invalid=None):
    project = tmp_path / "dbt"
    shutil.copytree(REPO / "dbt", project, ignore=shutil.ignore_patterns("target", "logs", ".user.yml"))
    (project / "tests/assert_review_macros.sql").write_text(
        "{{ config(tags=['bronze']) }}\n"
        "select 'ratio' as failed where {{ safe_ratio('1', '0') }} is not null\n"
        "union all select 'utc' where {{ utc_date(\"timestamptz '2026-12-05 00:30:00+07:00'\") }} <> date '2026-12-04'",
        encoding="utf-8")
    lake, expected = tmp_path / "lake", {}
    for dataset, model in CANDLES.items():
        rows = []
        for symbol, hour in [("BTC", 23), ("XYZ", 24)]:
            start = datetime(2026, 12, 4, tzinfo=UTC) + timedelta(hours=hour) if dataset.endswith("1h") else datetime(2026, 12, 4, tzinfo=UTC)
            venue = "okx" if dataset.startswith("okx") else "binance"
            interval = "1h" if dataset.endswith("1h") else "1d"
            close_time = start + (timedelta(hours=1) if interval == "1h" else timedelta(days=1))
            price = Decimal("0.0000043171")
            row = {"symbol": symbol, "venue": venue, "interval": interval, "bar_ts": start,
                   "close_time": close_time - timedelta(milliseconds=1) if venue == "binance" else close_time,
                   **{k: price for k in ["open", "high", "low", "close"]}, "volume": Decimal("123456.00000000001"),
                   "quote_asset_volume": Decimal("5232476.44814709889"), "taker_buy_base_vol": Decimal("1") if venue == "binance" else None,
                   "taker_buy_quote_vol": Decimal("1") if venue == "binance" else None,
                   "volume_ccy": Decimal("123456.00000000001") if venue == "okx" else None,
                   "number_of_trades": 4 if venue == "binance" else None, "raw_fields_json": "[]",
                   "_ingested_at": datetime(2026, 12, 6, tzinfo=UTC), "_run_id": "fixture",
                   "_body_sha256": "0" * 64, "_raw_file": f"raw/fixture-{symbol}.jsonl.gz"}
            if invalid == "null_key" and dataset == "binance_ohlcv_1h" and symbol == "BTC":
                row["venue"] = None
            if invalid == "missing_provenance":
                row["_raw_file"] = None
            rows.append(row)
        if invalid == "duplicate_candle" and dataset == "binance_ohlcv_1h":
            rows.append(dict(rows[0]))
        schema = CANDLE_ARROW_SCHEMA
        if invalid == "missing_column" and dataset == "binance_ohlcv_1h":
            schema = pa.schema([f for f in schema if f.name != "close"])
        for day in {r["bar_ts"].date() for r in rows}:
            partition_day = day - timedelta(days=1) if invalid == "wrong_partition" and dataset == "binance_ohlcv_1h" else day
            path = lake / "bronze" / dataset / f"dt={partition_day}" / "part-0.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist([r for r in rows if r["bar_ts"].date() == day], schema=schema), path)
        expected[model] = rows
    row = {"symbol": "XYZ", "snapshot_dt": datetime(2026, 12, 5).date(), "sector": "Infra",
           **{k: None for k in METRICS}, "tvl_source_kind": "none",
           "metrics_json": json.dumps({k: {"status": "not_configured", "value": None} for k in METRICS}),
           "source_metadata_json": "{}", "_ingested_at": datetime(2026, 12, 6, tzinfo=UTC),
           "_run_id": "fixture", "_body_sha256": "{}", "_raw_file": "{}"}
    path = lake / "bronze/defillama_daily/dt=2026-12-05/part-0.parquet"
    path.parent.mkdir(parents=True)
    if invalid == "missing_provenance":
        row["_raw_file"] = None
    snapshots = [row, dict(row)] if invalid == "duplicate_snapshot" else [row]
    pq.write_table(pa.Table.from_pylist(snapshots, schema=DEFILLAMA_ARROW_SCHEMA), path)
    expected["brz_defillama_daily"] = [row]
    return project, lake, expected


def build(project, lake, tmp_path, attempt=0):
    executable = shutil.which("dbt", path=str(Path(sys.executable).parent))
    assert executable, "Install requirements-ci.txt"
    target = tmp_path / f"target-{attempt}"
    result = subprocess.run(
        [executable, "build", "--project-dir", str(project), "--profiles-dir", str(project),
         "--target", "dev", "--select", "tag:bronze", "--vars", json.dumps({"lake_root": lake.as_posix()}),
         "--target-path", str(target)],
        env={**os.environ, "DUCKDB_PATH": str(tmp_path / "bronze.duckdb"), "DBT_LOG_PATH": str(tmp_path / "logs"),
             "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "TZ": "UTC"},
        capture_output=True, text=True, timeout=120)
    return result, target


def test_audit_preserves_canonical_bytes_for_candles_and_snapshots(tmp_path):
    _, lake, _ = project_and_lake(tmp_path)
    for path in lake.rglob("*.parquet"):
        rows = pq.ParquetFile(path).read().to_pylist()
        assert list(partition_rows(path)) == [
            (business_values(row), json_bytes(business_values(row)) + b"\n") for row in rows
        ]


def test_required_columns_catch_missing_provenance_on_every_view(tmp_path):
    project, lake, _ = project_and_lake(tmp_path, "missing_provenance")
    result, target = build(project, lake, tmp_path)
    assert result.returncode == 1, result.stdout + result.stderr
    tests = json.loads((target / "run_results.json").read_text())["results"]
    failures = [t for t in tests if t["status"] != "pass" and t["unique_id"].startswith("test.")]
    assert len(failures) == 4
    assert all(t["status"] == "fail" and ".required_columns_" in t["unique_id"] for t in failures)


def test_bronze_rebuild_preserves_precision_nulls_history_and_provenance(tmp_path):
    project, lake, expected = project_and_lake(tmp_path)
    source_hashes = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in lake.rglob("*.parquet")}
    for attempt in range(2):
        result, target = build(project, lake, tmp_path, attempt)
        assert result.returncode == 0, result.stdout + result.stderr
        outcomes = json.loads((target / "run_results.json").read_text())["results"]
        assert all(r["status"] in {"success", "pass"} for r in outcomes)
        assert sum(r["unique_id"].startswith("model.") for r in outcomes) == 4
        manifest = json.loads((target / "manifest.json").read_text())
        with duckdb.connect(str(tmp_path / "bronze.duckdb"), read_only=True) as connection:
            for model, source_rows in expected.items():
                relation = manifest["nodes"][f"model.crypto_quant.{model}"]["relation_name"]
                cursor = connection.execute(f"SELECT * FROM {relation} ORDER BY symbol")
                names = [c[0] for c in cursor.description]
                actual = [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]
                assert len(actual) == len(source_rows)
                for row, source in zip(actual, sorted(source_rows, key=lambda r: r["symbol"]), strict=True):
                    assert {k: row[k] for k in source} == source
                    assert row["dt"] == (source["bar_ts"].date() if "bar_ts" in source else source["snapshot_dt"])
                types = {r[0]: r[1] for r in connection.execute(f"DESCRIBE {relation}").fetchall()}
                for column in (["tvl_usd", "fees_24h_usd"] if model == "brz_defillama_daily" else ["close", "volume", "quote_asset_volume"]):
                    assert types[column] == "DECIMAL(38,18)"
    assert {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in source_hashes} == source_hashes


@pytest.mark.parametrize("invalid", ["null_key", "wrong_partition", "missing_column", "duplicate_candle", "duplicate_snapshot"])
def test_bronze_rejects_broken_input_contract(tmp_path, invalid):
    project, lake, _ = project_and_lake(tmp_path, invalid)
    result, _ = build(project, lake, tmp_path)
    assert result.returncode != 0, f"Bronze silently accepted {invalid}"
