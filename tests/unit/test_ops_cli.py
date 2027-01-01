"""Unit tests for read-only watchdog and SHA-256 backup maintenance CLIs."""
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from src.ops import maintenance, watchdog


def _seed_ops_db(path, *, evaluated_at="2026-12-24T04:00:00+00:00", stale_series=0, pipeline_status="HEALTHY"):
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE SCHEMA main_ops")
        conn.execute("CREATE SCHEMA main_audit")
        conn.execute(
            """
            CREATE TABLE main_ops.ops_quality_summary (
                as_of_dt DATE,
                evaluated_at_utc TIMESTAMPTZ,
                total_assets INTEGER,
                ranked_assets INTEGER,
                partial_assets INTEGER,
                stale_fundamental_assets INTEGER,
                fresh_series INTEGER,
                warn_series INTEGER,
                stale_series INTEGER,
                not_configured_series INTEGER,
                okx_outliers_total INTEGER,
                pipeline_status VARCHAR
            )
            """
        )
        conn.execute(
            """
            INSERT INTO main_ops.ops_quality_summary VALUES (
                DATE '2026-12-23', CAST(? AS TIMESTAMPTZ),
                50, 30, 20, 0, ?, 0, ?, 14, 1, ?
            )
            """,
            [evaluated_at, 186 - stale_series, stale_series, pipeline_status],
        )
        conn.execute(
            """
            CREATE TABLE main_ops.ops_symbol_freshness (
                symbol VARCHAR,
                sector VARCHAR,
                dataset VARCHAR,
                is_configured BOOLEAN,
                latest_ts TIMESTAMPTZ,
                latest_ingested_at TIMESTAMPTZ,
                lag_hours INTEGER,
                freshness_status VARCHAR,
                evaluated_at_utc TIMESTAMPTZ
            )
            """
        )
        if stale_series > 0:
            conn.execute(
                """
                INSERT INTO main_ops.ops_symbol_freshness VALUES (
                    'SOL', 'Layer1', 'binance_ohlcv_1h', TRUE,
                    CAST('2026-12-23T10:00:00+00:00' AS TIMESTAMPTZ),
                    CAST('2026-12-23T11:05:00+00:00' AS TIMESTAMPTZ),
                    18, 'STALE', CAST(? AS TIMESTAMPTZ)
                )
                """,
                [evaluated_at],
            )
            conn.execute("CREATE TABLE main_audit.assert_no_stale_active_symbols (symbol VARCHAR)")
            conn.execute("INSERT INTO main_audit.assert_no_stale_active_symbols VALUES ('SOL')")


def test_watchdog_healthy_returns_zero(tmp_path, capsys):
    db_path = tmp_path / "gold.duckdb"
    _seed_ops_db(db_path)
    code = watchdog.main(
        ["--duckdb-path", str(db_path), "--max-lag-hours", "3", "--as-of", "2026-12-24T05:30:00Z"]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 0
    assert payload["status"] == "healthy"
    assert payload["issues"] == []
    assert payload["summary"]["evaluation_age_hours"] == 1.5


def test_watchdog_catches_stale_symbol_and_audit_rows(tmp_path, capsys):
    db_path = tmp_path / "gold.duckdb"
    _seed_ops_db(db_path, stale_series=1, pipeline_status="DEGRADED")
    code = watchdog.main(
        ["--duckdb-path", str(db_path), "--max-lag-hours", "3", "--as-of", "2026-12-24T05:00:00Z"]
    )
    payload = json.loads(capsys.readouterr().out)
    assert code == 2
    assert payload["status"] == "degraded"
    assert any("stale_series=1" in item for item in payload["issues"])
    assert payload["non_fresh_series"][0]["symbol"] == "SOL"
    assert payload["audit_tables"]["assert_no_stale_active_symbols"] == 1


def test_watchdog_catches_stale_evaluation_lag(tmp_path):
    db_path = tmp_path / "gold.duckdb"
    _seed_ops_db(db_path, evaluated_at="2026-12-24T04:00:00+00:00")
    report = watchdog.inspect_health(
        db_path, max_lag_hours=3, as_of_utc=datetime(2026, 12, 24, 10, 0, tzinfo=UTC)
    )
    assert report["status"] == "degraded"
    assert any("evaluation_age_hours=6.0>3.0" in item for item in report["issues"])


def test_watchdog_missing_db_returns_degraded(tmp_path):
    report = watchdog.inspect_health(tmp_path / "missing.duckdb")
    assert report["status"] == "degraded"
    assert "missing_duckdb_file" in report["issues"]


@pytest.mark.parametrize("state", ["missing_db", "missing_ops", "empty_summary", "healthy"])
def test_watchdog_checks_serving_even_when_local_ops_unavailable(tmp_path, monkeypatch, state):
    db_path = tmp_path / "gold.duckdb"
    if state == "missing_ops":
        with duckdb.connect(str(db_path)):
            pass
    elif state != "missing_db":
        _seed_ops_db(db_path)
        if state == "empty_summary":
            with duckdb.connect(str(db_path)) as conn:
                conn.execute("DELETE FROM main_ops.ops_quality_summary")
    calls = []

    def serving(conn, **kwargs):
        calls.append(conn)
        return {"status": "degraded", "issues": ["missing_serving_release=hourly"]}

    monkeypatch.setattr(watchdog, "inspect_serving_health", serving)
    report = watchdog.inspect_health(
        db_path, as_of_utc=datetime(2026, 12, 24, 5, tzinfo=UTC), serving_conn="reader"
    )
    assert calls == ["reader"]
    assert report["serving"]["status"] == "degraded"
    assert "missing_serving_release=hourly" in report["issues"]


@pytest.mark.parametrize(
    "flag",
    [
        "--max-lag-hours",
        "--max-daily-release-lag-hours",
        "--max-hourly-release-lag-hours",
        "--max-history-release-lag-hours",
    ],
)
@pytest.mark.parametrize("value", ["nan", "inf", "-inf"])
def test_watchdog_rejects_nonfinite_thresholds(flag, value):
    with pytest.raises(SystemExit) as exc:
        watchdog.main([f"{flag}={value}"])
    assert exc.value.code == 2


def test_maintenance_backup_verify_restore_and_tamper_detection(tmp_path, capsys):
    lake = tmp_path / "lake"
    (lake / "bronze" / "binance_ohlcv_1h" / "dt=2026-12-24").mkdir(parents=True)
    parquet_stub = lake / "bronze" / "binance_ohlcv_1h" / "dt=2026-12-24" / "part-0.parquet"
    parquet_stub.write_bytes(b"PAR1stub")
    (lake / ".lake-id").write_text("0123456789abcdef0123456789abcdef", encoding="utf-8")
    (lake / "defillama_snapshots").mkdir(parents=True)
    (lake / "defillama_snapshots" / "2026-12-24.json").write_text('{"run_id":"r1"}', encoding="utf-8")

    (lake / "raw").mkdir()
    (lake / "raw/bars.gz").write_bytes(b"raw-fixture")
    db_path = tmp_path / "gold.duckdb"
    _seed_ops_db(db_path)
    backup_root = tmp_path / "backups"

    rejected = lake / "_quarantine" / "binance_ohlcv_1h" / "expired.jsonl.gz"
    rejected.parent.mkdir(parents=True)
    rejected.write_bytes(b"quarantined")
    os.utime(rejected, (100, 100))
    (lake / ".writer.lock").touch()

    code = maintenance.main(
        [
            "--lake-root",
            str(lake),
            "--duckdb-path",
            str(db_path),
            "--backup-dir",
            str(backup_root),
            "--verify-restore",
            "--keep-last",
            "2",
        ]
    )
    report = json.loads(capsys.readouterr().out)
    assert code == 0
    assert report["status"] == "ok"
    assert report["bronze_parquet_files"] == 1
    assert report["verification"]["verified_files"] == 7
    assert report["verification"]["full_lake"]
    restored = Path(report["backup_dir"]) / "lake"
    assert rejected.exists()
    assert (restored / rejected.relative_to(lake)).read_bytes() == b"quarantined"
    assert maintenance.main(["--lake-root", str(lake), "--prune-quarantine-only"]) == 0
    assert not rejected.exists()
    assert (restored / "raw/bars.gz").read_bytes() == b"raw-fixture"
    assert (restored / parquet_stub.relative_to(lake)).read_bytes() == b"PAR1stub"
    assert report["verification"]["restored_duckdb_schemas"]["main_ops"] == 2

    manifest = Path(report["backup_dir"]) / "manifest.json"
    original = json.loads(manifest.read_text())
    files = original["files"]
    for invalid, reason in [
        ([], "Empty backup"),
        ([f for f in files if f["kind"] != "duckdb"], "Incomplete backup"),
        (files + [files[0]], "duplicate"),
        ([{"relative_path": "../other"}], "Invalid"),
    ]:
        manifest.write_text(json.dumps({**original, "files": invalid}))
        with pytest.raises(ValueError, match=reason):
            maintenance.verify_backup_dir(report["backup_dir"])
    manifest.write_text(json.dumps(original))

    # Tamper with a backed-up file and confirm verify_backup_dir rejects it
    tampered = next((backup_root / report["backup_dir"]).glob("lake/.lake-id"))
    tampered.write_text("corrupted", encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        maintenance.verify_backup_dir(report["backup_dir"])
