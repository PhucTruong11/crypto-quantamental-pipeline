"""End-to-end PostgreSQL 16 integration tests for Serving WAP, permissions, rollback, and web API.

Requires an isolated disposable PostgreSQL instance initialized with tests/ci/postgres.sql.
Activate via CRYPTO_QUANT_TEST_PGHOST (and optional CRYPTO_QUANT_TEST_PGPORT, default 5432).
"""
from __future__ import annotations

import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from psycopg.errors import InsufficientPrivilege

from dashboard import data as dashboard_data
from infra.runtime.db import connect
from src.load import cli as load_cli
from src.load.wap import (
    AuditFailedError,
    ReleaseCollisionError,
    StaleReleaseError,
    ensure_serving_schema,
    list_releases,
    publish_scope,
    rollback_scope,
)
from src.ops.watchdog import inspect_health
from tests.unit.test_serving_wap import seed_fixture_gold_duckdb

TEST_PGHOST = os.environ.get("CRYPTO_QUANT_TEST_PGHOST", "")
TEST_PGPORT = os.environ.get("CRYPTO_QUANT_TEST_PGPORT", "5432")
TEST_OWNER_PW = os.environ.get("CRYPTO_QUANT_TEST_OWNER_PASSWORD", "ci-owner-only")
TEST_READER_PW = os.environ.get("CRYPTO_QUANT_TEST_READER_PASSWORD", "ci-reader-only")

pytestmark = pytest.mark.skipif(
    not TEST_PGHOST,
    reason="Set CRYPTO_QUANT_TEST_PGHOST to run live disposable PostgreSQL 16 Serving WAP tests.",
)


def _open_role(monkeypatch, role: str):
    monkeypatch.setenv("PGHOST", TEST_PGHOST)
    monkeypatch.setenv("PGPORT", TEST_PGPORT)
    monkeypatch.setenv("PGDATABASE", "crypto_quant_dev")
    monkeypatch.setenv("PGUSER", f"crypto_quant_{role}")
    monkeypatch.setenv("PGPASSWORD", TEST_OWNER_PW if role == "owner" else TEST_READER_PW)
    return connect(role)


@pytest.fixture
def clean_serving_db(monkeypatch):
    """Reset Serving WAP tables/views and test state watermark in the disposable database."""
    with _open_role(monkeypatch, "owner") as owner:
        ensure_serving_schema(owner)
        with owner.transaction():
            owner.execute("TRUNCATE state.serving_active_release, state.serving_release_events, state.serving_releases CASCADE")
            owner.execute("DROP TABLE IF EXISTS state.wap_test_ingestion_watermark")
            owner.execute(
                """
                CREATE TABLE state.wap_test_ingestion_watermark (
                    symbol text NOT NULL,
                    dataset text NOT NULL,
                    last_bar_ts timestamptz NOT NULL,
                    last_success_at timestamptz NOT NULL DEFAULT now(),
                    status text NOT NULL,
                    PRIMARY KEY (symbol, dataset)
                )
                """
            )
            owner.execute(
                """
                INSERT INTO state.wap_test_ingestion_watermark (symbol, dataset, last_bar_ts, status)
                VALUES ('BTC', 'binance_ohlcv_1h', '2026-12-24T23:00:00Z', 'active')
                """
            )
    yield


def test_full_wap_lifecycle_fault_isolation_retry_rollback_and_web_api(
    clean_serving_db, monkeypatch, tmp_path
):
    db_v1 = tmp_path / "gold_v1.duckdb"
    v1_btc = Decimal("95000.123456789012345678")
    seed_fixture_gold_duckdb(
        db_v1,
        day=date(2026, 12, 24),
        btc_close=v1_btc,
        hourly_as_of=datetime(2026, 12, 24, 23, 0, tzinfo=UTC),
        ops_evaluated_at=datetime(2026, 12, 25, 0, 15, tzinfo=UTC),
    )

    # 1. Publish v1 (all scopes: hourly + daily + ops) atomically
    with _open_role(monkeypatch, "owner") as owner:
        res_v1 = publish_scope(
            owner,
            db_v1,
            "all",
            as_of_utc="2026-12-25T00:00:00Z",
            state_prefix="wap_test_",
        )
        assert res_v1["status"] == "published"
        assert set(res_v1["published"]) == {"hourly", "daily", "history", "ops"}
        daily_v1_id = res_v1["published"]["daily"]["release_id"]
        history_v1_id = res_v1["published"]["history"]["release_id"]
        hourly_v1_id = res_v1["published"]["hourly"]["release_id"]

        # Verify daily release tracks source_hourly_release_id lineage
        rel_rows = {r["scope"]: r for r in list_releases(owner) if r["is_current"]}
        assert rel_rows["daily"]["source_hourly_release_id"] == hourly_v1_id

    # Verify exact NUMERIC(38,18), negative L2 revenue, 0 vs NULL, and real watermarks via reader
    with _open_role(monkeypatch, "reader") as reader:
        exact_btc = reader.execute(
            "SELECT close FROM serving.fact_price_daily WHERE symbol = 'BTC'"
        ).fetchone()[0]
        assert exact_btc == v1_btc

        snap_v1 = dashboard_data.read_serving(reader)
        assert dashboard_data.validate(snap_v1)
        assert snap_v1["quality"][0]["last_day"] == "2026-12-24"
        assert len(snap_v1["hourly_days"]) == 2
        assert len(snap_v1["defi_history"]) == 1
        assert snap_v1["defi_history"][0]["revenue_30d"] == -144.5
        ops_map = {r["symbol"]: r for r in snap_v1["ops"]}
        assert ops_map["BTC"]["watermark_utc"] == "2026-12-24T23:00:00+00:00"
        assert ops_map["ZK"]["watermark_utc"] is None
        assert ops_map["BTC"]["published_at"] is not None

        # Watchdog healthy on fresh Serving releases
        wd = inspect_health(
            db_v1,
            max_lag_hours=3.0,
            as_of_utc=datetime(2026, 12, 25, 1, 0, tzinfo=UTC),
            serving_conn=reader,
            max_daily_release_lag_hours=30.0,
        )
        assert wd["status"] == "healthy" and wd["serving"]["status"] == "healthy"

    # 2. Simulate MID-PUBLISH FAILURE between fact_price_daily and screener_score
    db_v2 = tmp_path / "gold_v2.duckdb"
    v2_btc = Decimal("99000.500000000000000000")
    seed_fixture_gold_duckdb(
        db_v2,
        day=date(2026, 12, 25),
        btc_close=v2_btc,
        hourly_as_of=datetime(2026, 12, 25, 23, 0, tzinfo=UTC),
        ops_evaluated_at=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
    )

    with _open_role(monkeypatch, "owner") as owner:
        with pytest.raises(RuntimeError, match="Injected mid-publish failure after staging fact_price_daily"):
            publish_scope(
                owner,
                db_v2,
                "daily",
                release_id="daily-v2-test",
                as_of_utc="2026-12-26T00:00:00Z",
                include_ops=False,
                fail_after_table="fact_price_daily",
            )
        # Confirm partial staged rows exist physically in private state schema & failure is recorded
        staged_cnt = owner.execute(
            "SELECT count(*) FROM state.serving_fact_price_daily WHERE release_id = 'daily-v2-test'"
        ).fetchone()[0]
        assert staged_cnt == 2
        fail_status = owner.execute(
            "SELECT status, error_message FROM state.serving_releases WHERE release_id = 'daily-v2-test'"
        ).fetchone()
        assert fail_status[0] == "FAILED" and "fact_price_daily" in fail_status[1]

    # Reader MUST STILL SEE 100% of v1 across BOTH fact_price_daily and screener_score!
    with _open_role(monkeypatch, "reader") as reader:
        snap_during_fail = dashboard_data.read_serving(reader)
        assert dashboard_data.validate(snap_during_fail)
        assert snap_during_fail["quality"][0]["last_day"] == "2026-12-24"
        assert {r["day"] for r in snap_during_fail["assets"]} == {"2026-12-24"}
        assert snap_during_fail["bars"][0]["close"] == float(v1_btc)

    # 3. Retry SAME failed release_id -> clean recovery, ZERO duplicate rows
    with _open_role(monkeypatch, "owner") as owner:
        res_v2 = publish_scope(
            owner,
            db_v2,
            "daily",
            release_id="daily-v2-test",
            as_of_utc="2026-12-26T00:00:00Z",
            include_ops=False,
        )
        assert res_v2["status"] == "published"
        assert res_v2["published"]["daily"]["release_id"] == "daily-v2-test"
        assert res_v2["published"]["daily"]["previous_release_id"] == daily_v1_id

        # Duplicate retry of ALREADY PUBLISHED release_id -> idempotent no-op
        res_v2_dup = publish_scope(
            owner,
            db_v2,
            "daily",
            release_id="daily-v2-test",
            as_of_utc="2026-12-26T00:00:00Z",
            include_ops=False,
        )
        assert res_v2_dup["status"] == "already_published"

        # Reusing published release_id with modified payload -> ReleaseCollisionError
        db_v2_tampered = tmp_path / "gold_v2_tampered.duckdb"
        seed_fixture_gold_duckdb(db_v2_tampered, day=date(2026, 12, 25), btc_close=Decimal("100000"))
        with pytest.raises(ReleaseCollisionError):
            publish_scope(
                owner,
                db_v2_tampered,
                "daily",
                release_id="daily-v2-test",
                as_of_utc="2026-12-26T00:00:00Z",
                include_ops=False,
            )

        # Older release_id / older as_of_utc -> StaleReleaseError
        with pytest.raises(StaleReleaseError):
            publish_scope(
                owner,
                db_v1,
                "daily",
                as_of_utc="2026-12-25T00:00:00Z",
                include_ops=False,
            )

    # Verify CLI status works with read-only reader role and FastAPI/Streamlit read live Serving
    monkeypatch.setenv("PGHOST", TEST_PGHOST)
    monkeypatch.setenv("PGPORT", TEST_PGPORT)
    monkeypatch.setenv("PGDATABASE", "crypto_quant_dev")
    monkeypatch.setenv("PGUSER", "crypto_quant_reader")
    monkeypatch.setenv("PGPASSWORD", TEST_READER_PW)
    assert load_cli.main(["status", "--role", "reader", "--scope", "daily"]) == 0

    try:
        from fastapi.testclient import TestClient
        from web.backend import main as web_main
    except ModuleNotFoundError:
        web_main = None

    if web_main is not None:
        monkeypatch.setenv("DASHBOARD_SOURCE", "serving")
        monkeypatch.setattr(web_main, "_cache", None)
        with TestClient(web_main.app) as client:
            resp = client.get("/api/dashboard")
            assert resp.status_code == 200
            body = resp.json()
            assert body["preview"] is False
            assert body["release"] == "2026-12-25"
            assert body["bars"][0]["close"] == 99000.5
            assert len(body["hourly_days"]) == 2
            assert len(body["defi_history"]) == 1
            assert len(body["ops"]) == 2

    # 4. Pointer-only ROLLBACK back to v1 (zero re-ingestion / dbt rebuild!)
    with _open_role(monkeypatch, "owner") as owner:
        rb = rollback_scope(owner, "daily", reason="verify instant rollback")
        assert rb["status"] == "rolled_back"
        assert rb["from_release_id"] == "daily-v2-test"
        assert rb["to_release_id"] == daily_v1_id

        events = owner.execute(
            "SELECT action, from_release_id, to_release_id FROM state.serving_release_events "
            "WHERE scope = 'daily' ORDER BY event_id"
        ).fetchall()
        assert events == [
            ("PUBLISH", None, daily_v1_id),
            ("PUBLISH", daily_v1_id, "daily-v2-test"),
            ("ROLLBACK", "daily-v2-test", daily_v1_id),
        ]

    # Reader immediately sees v1 again!
    with _open_role(monkeypatch, "reader") as reader:
        snap_after_rb = dashboard_data.read_serving(reader)
        assert dashboard_data.validate(snap_after_rb)
        assert snap_after_rb["quality"][0]["last_day"] == "2026-12-24"
        assert snap_after_rb["bars"][0]["close"] == float(v1_btc)
        assert len(snap_after_rb["defi_history"]) == 1

    # 5. Independent history publish & rollback leave daily pointer completely untouched!
    with _open_role(monkeypatch, "owner") as owner:
        res_h2 = publish_scope(
            owner,
            db_v2,
            "history",
            release_id="history-v2-test",
            as_of_utc="2026-12-26T00:00:00Z",
            include_ops=False,
        )
        assert res_h2["status"] == "published"
        assert set(res_h2["published"]) == {"history"}
        assert res_h2["published"]["history"]["previous_release_id"] == history_v1_id
        active = {r["scope"]: r["release_id"] for r in list_releases(owner) if r["is_current"]}
        assert active["daily"] == daily_v1_id
        assert active["history"] == "history-v2-test"

        rb_h = rollback_scope(owner, "history", reason="verify decoupled history rollback")
        assert rb_h["to_release_id"] == history_v1_id
        active_after = {r["scope"]: r["release_id"] for r in list_releases(owner) if r["is_current"]}
        assert active_after["daily"] == daily_v1_id
        assert active_after["history"] == history_v1_id


def test_audit_blocks_mixed_dates_future_fundamental_and_unclosed_candles(
    clean_serving_db, monkeypatch, tmp_path
):
    with _open_role(monkeypatch, "owner") as owner:
        # Mixed daily dates (screener_score on 2026-12-23 while fact_price_daily max is 2026-12-24)
        db_mixed = tmp_path / "mixed.duckdb"
        seed_fixture_gold_duckdb(db_mixed, day=date(2026, 12, 24), screener_day=date(2026, 12, 23))
        with pytest.raises(AuditFailedError, match="as_of_dt <> fact_price_daily"):
            publish_scope(owner, db_mixed, "daily", as_of_utc="2026-12-25T00:00:00Z", include_ops=False)

        # Future fundamental snapshot_dt > as_of_dt
        db_future_fund = tmp_path / "future_fund.duckdb"
        seed_fixture_gold_duckdb(
            db_future_fund,
            day=date(2026, 12, 24),
            fundamental_snapshot_dt=date(2026, 12, 25),
        )
        with pytest.raises(AuditFailedError, match="fundamental_snapshot_dt > as_of_dt"):
            publish_scope(owner, db_future_fund, "daily", as_of_utc="2026-12-25T00:00:00Z", include_ops=False)

        # Unclosed / future candle close_time > as_of_utc
        db_unclosed = tmp_path / "unclosed.duckdb"
        seed_fixture_gold_duckdb(db_unclosed, day=date(2026, 12, 24))
        with pytest.raises(AuditFailedError, match="unclosed/future candle close_time"):
            publish_scope(owner, db_unclosed, "daily", as_of_utc="2026-12-24T12:00:00Z", include_ops=False)

        # Open UTC day rejected for history scope too
        with pytest.raises(AuditFailedError, match="open/future UTC metric_date"):
            publish_scope(owner, db_unclosed, "history", as_of_utc="2026-12-24T12:00:00Z", include_ops=False)

        # Confirm zero active releases were created after all blocked audits
        assert owner.execute("SELECT count(*) FROM state.serving_active_release").fetchone()[0] == 0


def test_reader_least_privilege_permissions_after_serving_migrations(clean_serving_db, monkeypatch):
    # Create a fresh table in serving AFTER migrations to verify ALTER DEFAULT PRIVILEGES.
    with _open_role(monkeypatch, "owner") as owner:
        owner.execute("DROP TABLE IF EXISTS serving._wap_default_priv_probe")
        owner.execute("CREATE TABLE serving._wap_default_priv_probe (id integer PRIMARY KEY)")
        owner.execute("INSERT INTO serving._wap_default_priv_probe VALUES (1)")

    try:
        with _open_role(monkeypatch, "reader") as reader:
            # Reader CAN select every public Serving view and has NO write privilege on any of them
            for view in (
                "serving.serving_releases",
                "serving.fact_price_1h",
                "serving.feature_orderflow_1h",
                "serving.asset_baseline_7d",
                "serving.fact_price_daily",
                "serving.feature_technical_daily",
                "serving.fact_protocol_fundamental",
                "serving.fact_sector_correlation",
                "serving.fact_sector_corr_matrix",
                "serving.screener_score",
                "serving.insight_sector",
                "serving.feature_orderflow_daily",
                "serving.fact_defillama_history",
                "serving.pipeline_health",
                "serving.ops_quality_summary",
            ):
                reader.execute(f"SELECT count(*) FROM {view}").fetchone()
                privs = reader.execute(
                    """
                    SELECT has_table_privilege(current_user, %s, 'SELECT'),
                           has_table_privilege(current_user, %s, 'INSERT'),
                           has_table_privilege(current_user, %s, 'UPDATE'),
                           has_table_privilege(current_user, %s, 'DELETE'),
                           has_table_privilege(current_user, %s, 'TRUNCATE')
                    """,
                    (view, view, view, view, view),
                ).fetchone()
                assert privs == (True, False, False, False, False), f"Unexpected privileges on {view}: {privs}"

            # Default privileges on new tables in serving: SELECT allowed, all writes strictly InsufficientPrivilege
            assert reader.execute("SELECT id FROM serving._wap_default_priv_probe").fetchall() == [(1,)]
            for strict_denied in (
                "INSERT INTO serving._wap_default_priv_probe VALUES (2)",
                "UPDATE serving._wap_default_priv_probe SET id = 2",
                "DELETE FROM serving._wap_default_priv_probe",
                "CREATE TABLE serving.reader_forbidden (id int)",
                "SELECT * FROM state.serving_releases",
                "SELECT * FROM state.serving_active_release",
                "SELECT * FROM state.serving_fact_price_daily",
                "SELECT * FROM state.serving_screener_score",
                "SELECT * FROM state.wap_test_ingestion_watermark",
            ):
                with pytest.raises(InsufficientPrivilege):
                    reader.execute(strict_denied)

            # Direct DML against join views is also blocked
            for view_write in (
                "DELETE FROM serving.fact_price_daily",
                "INSERT INTO serving.serving_releases (release_id) VALUES ('hack')",
                "UPDATE serving.screener_score SET symbol = 'X'",
            ):
                with pytest.raises((InsufficientPrivilege, psycopg.errors.ObjectNotInPrerequisiteState)):
                    reader.execute(view_write)
    finally:
        with _open_role(monkeypatch, "owner") as owner:
            owner.execute("DROP TABLE IF EXISTS serving._wap_default_priv_probe")


def test_history_scope_migration_upgrades_legacy_three_scope_constraints(
    clean_serving_db, monkeypatch, tmp_path
):
    """Verify 003_serving_history_scope.sql idempotently upgrades existing 3-scope CHECK constraints."""
    with _open_role(monkeypatch, "owner") as owner:
        with owner.transaction():
            for tbl in ("serving_releases", "serving_active_release", "serving_release_events"):
                owner.execute(f"ALTER TABLE state.{tbl} DROP CONSTRAINT IF EXISTS {tbl}_scope_check")
                owner.execute(
                    f"ALTER TABLE state.{tbl} ADD CONSTRAINT {tbl}_scope_check "
                    "CHECK (scope IN ('hourly', 'daily', 'ops'))"
                )
        owner.execute("ALTER TABLE state.serving_releases ADD CONSTRAINT test_scope_length CHECK (length(scope) < 32)")
        # Re-running ensure_serving_schema must upgrade all 3 constraints cleanly to accept 'history'.
        ensure_serving_schema(owner)
        ensure_serving_schema(owner)  # Second pass proves idempotency.
        owner.execute("ALTER TABLE state.serving_releases DROP CONSTRAINT test_scope_length")

        db = tmp_path / "upgrade.duckdb"
        seed_fixture_gold_duckdb(db, day=date(2026, 12, 24))
        res = publish_scope(owner, db, "history", as_of_utc="2026-12-25T00:00:00Z", include_ops=False)
        assert res["status"] == "published"
        assert set(res["published"]) == {"history"}


def test_real_gold_catalog_readonly_smoke_publish_if_present(clean_serving_db, monkeypatch):
    real_gold = Path(__file__).resolve().parents[2] / ".local" / "duckdb" / "crypto_quant_gold.duckdb"
    if not real_gold.is_file():
        pytest.skip("Local Gold DuckDB catalog not present (CI runner)")

    with _open_role(monkeypatch, "owner") as owner:
        res = publish_scope(
            owner,
            real_gold,
            "all",
            hourly_window_days=14,
            state_prefix="wap_test_",
        )
        assert res["status"] == "published"
        assert res["published"]["daily"]["row_counts"]["screener_score"] == 50
        assert res["published"]["daily"]["row_counts"]["fact_price_daily"] >= 19000
        assert res["published"]["ops"]["row_counts"]["pipeline_health"] == 200

    with _open_role(monkeypatch, "reader") as reader:
        snap = dashboard_data.read_serving(reader)
        assert dashboard_data.validate(snap)
        assert len(snap["assets"]) == 50
        assert len(snap["defi_history"]) >= 4000
        assert len(snap["hourly_days"]) >= 4000
        assert len(snap["ops"]) == 200
