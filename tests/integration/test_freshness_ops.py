"""Two freshness layers on isolated files and SQL fixtures, without APIs or Serving writes."""
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from jinja2 import Environment, StrictUndefined

from tests.integration.test_dbt_bronze import REPO, project_and_lake


@pytest.mark.parametrize("age_hours,expected", [(0, "pass"), (7, "error")])
def test_dataset_freshness_checks_ingestion_age(tmp_path, age_hours, expected):
    project, lake, _ = project_and_lake(tmp_path)
    loaded = datetime.now(UTC) - timedelta(hours=age_hours)
    for path in lake.rglob("*.parquet"):
        table = pq.ParquetFile(path).read()
        index = table.schema.get_field_index("_ingested_at")
        values = pa.array([loaded] * len(table), type=table.schema.field(index).type)
        pq.write_table(table.set_column(index, table.schema.field(index), values), path)
    target = tmp_path / "freshness-target"
    result = subprocess.run(
        [shutil.which("dbt", path=str(Path(sys.executable).parent)), "source", "freshness",
         "--project-dir", str(project), "--profiles-dir", str(project), "--target", "dev",
         "--select", "source:lake_bronze.binance_ohlcv_1h",
         "--vars", json.dumps({"lake_root": lake.as_posix()}), "--target-path", str(target)],
        env={**os.environ, "DUCKDB_PATH": str(tmp_path / "source.duckdb"),
             "DBT_LOG_PATH": str(tmp_path / "logs"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
        capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == (0 if expected == "pass" else 1), result.stdout + result.stderr
    rows = json.loads((target / "sources.json").read_text())["results"]
    assert len(rows) == 1 and rows[0]["status"] == expected


def _symbol_freshness_sql(now):
    template = Environment(undefined=StrictUndefined)
    return template.from_string((REPO / "dbt/models/ops/ops_symbol_freshness.sql").read_text(encoding="utf-8")).render(
        config=lambda **kw: "", ref=lambda name: name,
        reference_utc=lambda: f"TIMESTAMPTZ '{now.isoformat()}'",
        utc_date=lambda expr: f"CAST({expr} AT TIME ZONE 'UTC' AS DATE)",
    )


@pytest.fixture
def freshness_db():
    with duckdb.connect() as conn:
        conn.execute("SET TimeZone='UTC'")
        conn.execute("""CREATE TABLE dim_asset AS SELECT symbol, 'sector' sector, true is_active,
            true is_current, NULL::VARCHAR okx_inst_id, NULL::VARCHAR tvl_slug,
            NULL::VARCHAR fees_slug, NULL::VARCHAR chain_name
            FROM (VALUES ('BTC'),('ARB')) assets(symbol)""")
        for model in ["stg_ohlcv_1h", "stg_ohlcv_1d", "stg_okx_ohlcv_1d"]:
            conn.execute(f"CREATE TABLE {model} (symbol VARCHAR, bar_ts TIMESTAMPTZ, bar_date DATE, _ingested_at TIMESTAMPTZ)")
        conn.execute("CREATE TABLE stg_protocol_fundamental (symbol VARCHAR, snapshot_dt DATE, _ingested_at TIMESTAMPTZ)")
        yield conn


def test_symbol_freshness_catches_silent_stale_and_excludes_unclosed_bars(freshness_db):
    conn = freshness_db
    now = datetime(2026, 12, 25, 6, tzinfo=UTC)
    for symbol, hour in [("BTC", 5), ("ARB", 0), ("ARB", 6)]:
        conn.execute("INSERT INTO stg_ohlcv_1h VALUES (?,?,?,?)", [symbol, now.replace(hour=hour), now.date(), now])
    conn.execute(f"CREATE TABLE freshness AS {_symbol_freshness_sql(now)}")
    actual = conn.execute("SELECT symbol, freshness_status FROM freshness WHERE dataset='binance_ohlcv_1h' ORDER BY symbol").fetchall()
    assert actual == [("ARB", "STALE"), ("BTC", "FRESH")]
    assert conn.execute("SELECT count(*) FROM freshness").fetchone()[0] == 8
    assert conn.execute("SELECT count(*) FROM freshness WHERE freshness_status='NOT_CONFIGURED'").fetchone()[0] == 4
    assert conn.execute("SELECT count(*) FROM freshness WHERE dataset='binance_ohlcv_1d' AND freshness_status='STALE'").fetchone()[0] == 2


@pytest.mark.parametrize("lag,status", [(0, "FRESH"), (10, "FRESH"), (30, "FRESH"), (31, "WARN"), (48, "WARN"), (49, "STALE")])
def test_daily_lag_starts_at_utc_close_for_both_venues(freshness_db, lag, status):
    conn = freshness_db
    opened = datetime(2026, 12, 27, tzinfo=UTC)
    now = opened + timedelta(days=1, hours=lag)
    conn.execute("UPDATE dim_asset SET okx_inst_id = 'BTC-USDT' WHERE symbol = 'BTC'")
    for model in ("stg_ohlcv_1d", "stg_okx_ohlcv_1d"):
        for bar in (opened, now.replace(hour=0)):
            conn.execute(f"INSERT INTO {model} VALUES ('BTC', ?, ?, ?)", [bar, bar.date(), now])
    rows = conn.execute(f"""
        SELECT dataset, latest_ts, latest_ingested_at, lag_hours, freshness_status
        FROM ({_symbol_freshness_sql(now)})
        WHERE symbol = 'BTC' AND dataset IN ('binance_ohlcv_1d', 'okx_ohlcv_1d')
        ORDER BY dataset
    """).fetchall()
    assert rows == [(dataset, opened, now, lag, status) for dataset in ("binance_ohlcv_1d", "okx_ohlcv_1d")]
