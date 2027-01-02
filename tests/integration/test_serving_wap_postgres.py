"""End-to-end PostgreSQL 16 integration tests for Serving WAP, permissions, rollback, and web API.

Requires an isolated disposable PostgreSQL instance initialized with tests/ci/postgres.sql.
Activate via CRYPTO_QUANT_TEST_PGHOST (and optional CRYPTO_QUANT_TEST_PGPORT, default 5432).
"""
from __future__ import annotations

import os
from datetime import UTC, date, datetime, timedelta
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
            owner.execute(
                "TRUNCATE state.serving_active_release, state.serving_release_events, "
                "state.serving_releases, state.serving_outbox, state.serving_scope_seq, "
                "state.serving_release_leases, state.serving_consumer_state, "
                "state.serving_consumer_events, state.serving_consumer_dlq CASCADE"
            )
            owner.execute("TRUNCATE state.deribit_current, state.btc_hourly_revisions")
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


def test_deribit_independent_transaction_and_cache(clean_serving_db, monkeypatch, tmp_path):
    from src.ingestion.deribit import HOUR, publish

    slot = datetime(2026, 12, 25, tzinfo=UTC)
    gold = tmp_path / "gold.duckdb"
    seed_fixture_gold_duckdb(
        gold, day=date(2026, 12, 24), btc_close=Decimal("95000"),
        hourly_as_of=slot - HOUR, ops_evaluated_at=slot,
    )
    rows = [(coin, date(2027, 1, 1), 1500, side, slot, 0, 50, 1500)
            for coin in ("BTC", "ETH") for side in ("C", "P")]
    with _open_role(monkeypatch, "owner") as owner, _open_role(monkeypatch, "reader") as reader:
        publish_scope(owner, gold, "all", as_of_utc=slot.isoformat(), state_prefix="wap_test_")
        before, data = dashboard_data.read_versioned_serving(reader)
        assert not data["options"]
        assert publish(owner, slot, rows) == "published"
        from scripts import serving_coverage

        # This fixture covers the price and options slices, without reconstructed history.
        monkeypatch.setattr(serving_coverage, "SOURCES", (serving_coverage.SOURCES[0],))
        with reader.cursor() as cur:
            report = serving_coverage.coverage(cur, fingerprints=True)
        assert report["options"]["BTC"]["contracts"] == 2
        assert report["series"]["binance_ohlcv_1h"]["symbols"]["BTC"]["missing"] == 0
        after, updated = dashboard_data.read_versioned_serving(reader, before)
        assert after != before and updated["bars"] == data["bars"]
        assert len(updated["options"]) == 4
        assert publish(owner, slot, rows) == "already_published"
        assert publish(owner, slot - HOUR, rows) == "older_slot"
        with pytest.raises(ValueError):
            publish(owner, slot, rows[:-1])
        with pytest.raises(psycopg.errors.UniqueViolation):
            publish(owner, slot + HOUR, rows + rows)
        assert dashboard_data.read_versioned_serving(reader, after) == (after, None)
        assert len(dashboard_data.read_versioned_serving(reader)[1]["options"]) == 4
        with pytest.raises(InsufficientPrivilege):
            reader.execute("DELETE FROM serving.option_chain")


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

        _, versioned = dashboard_data.read_versioned_serving(reader)
        audit = versioned["lineage"]["daily"]
        assert audit["release_id"] == daily_v1_id
        assert audit["source_hourly_release_id"] == hourly_v1_id
        assert audit["row_counts"]["fact_price_daily"] == 2
        assert audit["published_at"] and audit["checksum_sha256"]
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

    # Verify CLI status works with read-only reader role and FastAPI reads live Serving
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
                "SELECT * FROM state.serving_scope_seq",
                "SELECT * FROM state.serving_outbox",
                "SELECT * FROM state.serving_release_leases",
                "SELECT * FROM state.serving_consumer_state",
                "SELECT * FROM state.serving_consumer_events",
                "SELECT * FROM state.serving_consumer_dlq",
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


def test_p5d_transactional_outbox_claim_check_relay_consumer_rollback_and_dlq(
    clean_serving_db, monkeypatch, tmp_path
):
    """End-to-end PostgreSQL 16 verification of Kafka Option D Outbox + Claim-Check + Consumer + DLQ."""
    from types import SimpleNamespace

    from src.load.outbox import (
        DLQ_TOPIC,
        RELEASE_TOPIC,
        InjectedOutboxFault,
        acquire_release_lease,
        consume_release_events,
        outbox_health,
        relay_pending_outbox,
        release_lease,
        resolve_dlq_event,
    )
    from src.load.wap import prune_releases

    class FakeBroker:
        def __init__(self):
            self.fail_produce = False
            self.topics: dict[tuple[str, int], list[SimpleNamespace]] = {}
            self.committed: dict[tuple[str, str, int], int] = {}

        def make_producer(self):
            broker = self

            def produce(topic, key, value, on_delivery, partition=0):
                if broker.fail_produce:
                    on_delivery("broker_unreachable", None)
                    return
                q = broker.topics.setdefault((topic, int(partition)), [])
                offset = len(q)
                rec = SimpleNamespace(
                    _topic=topic,
                    _partition=int(partition),
                    _offset=offset,
                    _key=key,
                    _value=value,
                    topic=lambda: topic,
                    partition=lambda: int(partition),
                    offset=lambda: offset,
                    key=lambda: key,
                    value=lambda: value,
                    error=lambda: None,
                )
                q.append(rec)
                on_delivery(None, rec)

            return SimpleNamespace(produce=produce, flush=lambda timeout=10.0: 0)

        def make_consumer(self, group_id: str, topic: str = RELEASE_TOPIC):
            broker = self
            paused: set[int] = set()
            cursors: dict[int, int] = {}

            class _Consumer:
                def poll(self, timeout=1.0):
                    parts = sorted(p for (t, p) in broker.topics if t == topic)
                    for p in parts:
                        if p in paused:
                            continue
                        pos = cursors.get(p, broker.committed.get((group_id, topic, p), 0))
                        q = broker.topics[(topic, p)]
                        if pos < len(q):
                            cursors[p] = pos + 1
                            return q[pos]
                    return None

                def commit(self, message, asynchronous=False):
                    key = (group_id, message.topic(), message.partition())
                    next_off = message.offset() + 1
                    broker.committed[key] = next_off
                    cursors[message.partition()] = next_off
                    return [SimpleNamespace(error=None, offset=next_off)]

                def seek(self, tp):
                    cursors[tp.partition] = tp.offset

                def pause(self, tps):
                    for tp in tps:
                        paused.add(tp.partition)

                def resume(self, tps):
                    for tp in tps:
                        paused.discard(tp.partition)

                def close(self):
                    paused.clear()

            return _Consumer()

    broker = FakeBroker()
    claim_dir = tmp_path / "serving-claims"

    db_v1 = tmp_path / "p5d_v1.duckdb"
    seed_fixture_gold_duckdb(
        db_v1,
        day=date(2026, 12, 24),
        btc_close=Decimal("95000.123456789012345678"),
        hourly_as_of=datetime(2026, 12, 24, 23, 0, tzinfo=UTC),
        ops_evaluated_at=datetime(2026, 12, 25, 0, 15, tzinfo=UTC),
    )

    with _open_role(monkeypatch, "owner") as owner:
        # 1. Mid-publish failure MUST emit 0 outbox rows, 0 scope_seq increments, and 0 orphan Claim-Check files.
        with pytest.raises(RuntimeError, match="Injected mid-publish failure"):
            publish_scope(
                owner,
                db_v1,
                "daily",
                release_id="daily-fail-no-outbox",
                as_of_utc="2026-12-25T00:00:00Z",
                include_ops=False,
                claim_check_dir=claim_dir,
                fail_after_table="fact_price_daily",
            )
        assert owner.execute("SELECT count(*) FROM state.serving_outbox").fetchone()[0] == 0
        assert owner.execute("SELECT count(*) FROM state.serving_scope_seq").fetchone()[0] == 0

        # 2. Multi-scope 1-TX publish ("all") writes 4 PENDING outbox rows sharing tx_id & batch_scopes,
        #    even when Kafka broker is DOWN!
        broker.fail_produce = True
        res_v1 = publish_scope(
            owner,
            db_v1,
            "all",
            as_of_utc="2026-12-25T00:00:00Z",
            claim_check_dir=claim_dir,
            state_prefix="wap_test_",
        )
        assert res_v1["status"] == "published"
        tx_ids = {info["tx_id"] for info in res_v1["published"].values()}
        assert len(tx_ids) == 1
        daily_v1 = res_v1["published"]["daily"]["release_id"]
        hourly_v1 = res_v1["published"]["hourly"]["release_id"]

        # Duplicate publish retry is idempotent and emits ZERO extra outbox rows.
        dup_v1 = publish_scope(
            owner,
            db_v1,
            "daily",
            release_id=daily_v1,
            as_of_utc="2026-12-25T00:00:00Z",
            include_ops=False,
            claim_check_dir=claim_dir,
        )
        assert dup_v1["status"] == "already_published"
        assert owner.execute("SELECT count(*) FROM state.serving_outbox").fetchone()[0] == 4

        # 3. Relay while broker is DOWN records attempts + backoff without affecting Serving reads.
        rel_down = relay_pending_outbox(owner, broker.make_producer(), backoff_base_seconds=0.01)
        assert rel_down["status"] == "degraded" and rel_down["acked"] == 0 and rel_down["failed"] == 4
        with _open_role(monkeypatch, "reader") as reader:
            assert dashboard_data.validate(dashboard_data.read_serving(reader))

        # 4. Head-of-line ordering: enqueue daily v2 (seq=2) while daily seq=1 is pushed into future backoff.
        db_v2 = tmp_path / "p5d_v2.duckdb"
        seed_fixture_gold_duckdb(
            db_v2,
            day=date(2026, 12, 25),
            btc_close=Decimal("99000.500000000000000000"),
            hourly_as_of=datetime(2026, 12, 25, 23, 0, tzinfo=UTC),
            ops_evaluated_at=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
        )
        res_v2 = publish_scope(
            owner,
            db_v2,
            "daily",
            release_id="daily-v2-p5d",
            as_of_utc="2026-12-26T00:00:00Z",
            include_ops=False,
            claim_check_dir=claim_dir,
        )
        assert res_v2["published"]["daily"]["scope_seq"] == 2
        with owner.transaction():
            owner.execute("UPDATE state.serving_outbox SET next_attempt_at = now() - interval '1 second'")
            owner.execute(
                "UPDATE state.serving_outbox SET next_attempt_at = now() + interval '10 minutes' "
                "WHERE scope = 'daily' AND scope_seq = 1"
            )
        broker.fail_produce = False
        rel_partial = relay_pending_outbox(owner, broker.make_producer())
        # Hourly, history, ops (seq=1) ACKed; daily seq=2 MUST NOT jump ahead of backed-off daily seq=1!
        assert {e["scope"] for e in rel_partial["events"]} == {"hourly", "history", "ops"}
        assert (RELEASE_TOPIC, 1) not in broker.topics

        # 5. Retention pin: PENDING daily v1 cannot be pruned even when keep_releases=2 and v3/v4 arrive;
        #    and crash after Kafka ACK before DB mark produces harmless duplicate handled by consumer.
        with owner.transaction():
            owner.execute("UPDATE state.serving_outbox SET next_attempt_at = now() - interval '1 second'")
        with pytest.raises(InjectedOutboxFault, match="after_ack_before_db"):
            relay_pending_outbox(owner, broker.make_producer(), fault="after_ack_before_db")
        # Kafka partition 1 received daily seq=1 once, DB still PENDING -> retry relays duplicate & ACKs both seq=1 & seq=2.
        rel_ok = relay_pending_outbox(owner, broker.make_producer())
        assert [e["scope_seq"] for e in rel_ok["events"] if e["scope"] == "daily"] == [1, 2]
        assert len(broker.topics[(RELEASE_TOPIC, 1)]) == 3  # seq=1 (dup), seq=1, seq=2

        # 6. Consumer crash after DB write before offset commit + multi-scope batch_complete barrier + duplicate skip.
        with pytest.raises(InjectedOutboxFault, match="after_db_before_offset_commit"):
            consume_release_events(
                owner,
                consumer_group="harness-ci",
                consumer=broker.make_consumer("harness-ci"),
                dlq_producer=broker.make_producer(),
                claim_root=claim_dir,
                require_claim_check=True,
                fault="after_db_before_offset_commit",
            )
        c_res = consume_release_events(
            owner,
            consumer_group="harness-ci",
            consumer=broker.make_consumer("harness-ci"),
            dlq_producer=broker.make_producer(),
            claim_root=claim_dir,
            require_claim_check=True,
            max_messages=20,
        )
        assert c_res["status"] == "ok"
        assert c_res["duplicates"] >= 2  # Crash recovery + relay duplicate both deduplicated cleanly!

        # Verify multi-scope barrier: exactly the 4th applied scope of v1's tx_id marked batch_complete=True.
        v1_tx = next(iter(tx_ids))
        barrier_flags = [
            r[0]["batch_complete"]
            for r in owner.execute(
                "SELECT result FROM state.serving_consumer_events "
                "WHERE consumer_group = 'harness-ci' AND tx_id = %s ORDER BY processed_at, scope",
                (v1_tx,),
            ).fetchall()
        ]
        assert barrier_flags.count(True) == 1 and barrier_flags[-1] is True

        # 7. Lease pin protects daily_v1 from pruning; after lease release & rollback, ROLLBACK invalidates daily-v2-p5d.
        acquire_release_lease(owner, "harness-ci", "daily", daily_v1, ttl_seconds=600)
        assert daily_v1 not in prune_releases(owner, "daily", keep_releases=1)
        release_lease(owner, "harness-ci", daily_v1)

        # A missing original file must not make the rollback event unreadable.
        old = claim_dir / "releases" / "daily" / daily_v1 / "manifest.json"
        old.rename(old.with_suffix(".unavailable"))
        rb = rollback_scope(owner, "daily", reason="invalidate bad v2", claim_check_dir=claim_dir)
        assert rb["scope_seq"] == 3
        relay_pending_outbox(owner, broker.make_producer())
        rb_consume = consume_release_events(
            owner,
            consumer_group="harness-ci",
            consumer=broker.make_consumer("harness-ci"),
            dlq_producer=broker.make_producer(),
            claim_root=claim_dir,
            require_claim_check=True,
        )
        assert rb_consume["status"] == "ok" and rb_consume["events"][0]["action"] == "ROLLBACK"
        v2_status = owner.execute(
            "SELECT status, invalidation_reason FROM state.serving_consumer_events "
            "WHERE consumer_group = 'harness-ci' AND release_id = 'daily-v2-p5d' AND action = 'PUBLISH'"
        ).fetchone()
        assert v2_status == ("INVALIDATED", "invalidate bad v2")
        active_consumer_rel = owner.execute(
            "SELECT active_release_id FROM state.serving_consumer_state "
            "WHERE consumer_group = 'harness-ci' AND scope = 'daily'"
        ).fetchone()[0]
        assert active_consumer_rel == daily_v1

        # 8. Poison Claim-Check on daily v3 (seq=4) -> DLQ pauses daily v4 (seq=5), while hourly v2 (seq=2) still advances!
        db_v3 = tmp_path / "p5d_v3.duckdb"
        seed_fixture_gold_duckdb(
            db_v3,
            day=date(2026, 12, 26),
            btc_close=Decimal("101000"),
            hourly_as_of=datetime(2026, 12, 26, 23, 0, tzinfo=UTC),
            ops_evaluated_at=datetime(2026, 12, 27, 0, 15, tzinfo=UTC),
        )
        db_v4 = tmp_path / "p5d_v4.duckdb"
        seed_fixture_gold_duckdb(
            db_v4,
            day=date(2026, 12, 27),
            btc_close=Decimal("102000"),
            hourly_as_of=datetime(2026, 12, 27, 23, 0, tzinfo=UTC),
            ops_evaluated_at=datetime(2026, 12, 28, 0, 15, tzinfo=UTC),
        )
        r3 = publish_scope(
            owner, db_v3, "daily", release_id="daily-v3-p5d",
            as_of_utc="2026-12-27T00:00:00Z", include_ops=False, claim_check_dir=claim_dir,
        )
        r4 = publish_scope(
            owner, db_v4, "daily", release_id="daily-v4-p5d",
            as_of_utc="2026-12-28T00:00:00Z", include_ops=False, claim_check_dir=claim_dir,
        )
        rh2 = publish_scope(
            owner, db_v3, "hourly", release_id="hourly-v2-p5d",
            as_of_utc="2026-12-27T00:00:00Z", include_ops=False, claim_check_dir=claim_dir,
        )
        assert (
            r3["published"]["daily"]["scope_seq"] == 4
            and r4["published"]["daily"]["scope_seq"] == 5
            and rh2["published"]["hourly"]["scope_seq"] == 2
        )
        relay_pending_outbox(owner, broker.make_producer())

        # Corrupt 1 byte in daily-v3-p5d Claim-Check Parquet file before consuming!
        v3_pq = claim_dir / "releases" / "daily" / "daily-v3-p5d" / "fact_price_daily.parquet"
        good_bytes = v3_pq.read_bytes()
        v3_pq.write_bytes(good_bytes[:-1] + bytes([good_bytes[-1] ^ 0xFF]))

        dlq_run = consume_release_events(
            owner,
            consumer_group="harness-ci",
            consumer=broker.make_consumer("harness-ci"),
            dlq_producer=broker.make_producer(),
            claim_root=claim_dir,
            require_claim_check=True,
            max_messages=10,
        )
        assert dlq_run["status"] == "degraded"
        assert dlq_run["dlq"] == 1 and dlq_run["blocked"] >= 1
        assert len(broker.topics[(DLQ_TOPIC, 0)]) == 1
        # Hourly v2 on partition 0 STILL applied despite daily partition 1 being blocked at seq=4!
        assert any(e["release_id"] == "hourly-v2-p5d" for e in dlq_run["events"])
        assert owner.execute(
            "SELECT last_applied_seq, blocked_seq FROM state.serving_consumer_state "
            "WHERE consumer_group = 'harness-ci' AND scope = 'daily'"
        ).fetchone() == (3, 4)

        # Health report flags the open DLQ pause.
        health_deg = outbox_health(owner)
        assert health_deg["status"] == "degraded" and len(health_deg["open_dlq"]) == 1

        # Restore intact v3 Parquet file, replay DLQ seq=4 -> unblocks daily so seq=5 applies on next poll!
        v3_pq.write_bytes(good_bytes)
        v3_eid = r3["published"]["daily"]["outbox_event_id"]
        rep_res = resolve_dlq_event(
            owner,
            consumer_group="harness-ci",
            event_id=v3_eid,
            action="replay",
            claim_root=claim_dir,
            require_claim_check=True,
            reason="restored intact v3 bundle",
        )
        assert rep_res["status"] == "replayed"
        unblocked_run = consume_release_events(
            owner,
            consumer_group="harness-ci",
            consumer=broker.make_consumer("harness-ci"),
            dlq_producer=broker.make_producer(),
            claim_root=claim_dir,
            require_claim_check=True,
            max_messages=10,
        )
        assert unblocked_run["status"] == "ok"
        assert [e["release_id"] for e in unblocked_run["events"]] == ["daily-v4-p5d"]
        assert owner.execute(
            "SELECT last_applied_seq, blocked_seq, active_release_id FROM state.serving_consumer_state "
            "WHERE consumer_group = 'harness-ci' AND scope = 'daily'"
        ).fetchone() == (5, None, "daily-v4-p5d")
        assert outbox_health(owner)["status"] == "healthy"
        assert hourly_v1 != "hourly-v2-p5d"


def test_parallel_scopes_complete_once(clean_serving_db, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from src.load.outbox import apply_release_event, build_release_event

    ready = Barrier(2)
    now = datetime.now(UTC)
    scopes = ["hourly", "ops"]

    def apply(conn, scope):
        event = build_release_event(
            tx_id="parallel", batch_scopes=scopes, scope=scope, scope_seq=1, action="PUBLISH",
            from_release_id=None, to_release_id=scope + "-1", as_of_utc=now, published_at_utc=now,
            source_hourly_release_id=None, checksum_sha256="a" * 64, row_counts={}, reason="fixture",
        )
        ready.wait(timeout=10)
        return apply_release_event(conn, consumer_group="parallel", event=event, verify_pg_release=False)

    with _open_role(monkeypatch, "owner") as a, _open_role(monkeypatch, "owner") as b:
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(apply, [a, b], scopes))
        assert sorted(row["batch_complete"] for row in results) == [False, True]
        assert a.execute("SELECT count(*) FROM state.serving_consumer_events "
                         "WHERE tx_id='parallel' AND result->>'batch_complete'='true'").fetchone() == (1,)


def test_batch_without_broker_retains_only_requested_versions(clean_serving_db, monkeypatch, tmp_path):
    monkeypatch.delenv("SERVING_CLAIM_CHECK_DIR", raising=False)
    monkeypatch.delenv("SERVING_OUTBOX_ENABLED", raising=False)
    path = tmp_path / "batch.duckdb"
    seed_fixture_gold_duckdb(
        path, day=date(2026, 12, 24), btc_close=Decimal("90000"),
        hourly_as_of=datetime(2026, 12, 24, 23, tzinfo=UTC),
        ops_evaluated_at=datetime(2026, 12, 25, tzinfo=UTC),
    )
    with _open_role(monkeypatch, "owner") as owner:
        for i in range(4):
            publish_scope(owner, path, "daily", release_id=f"version-{i}", include_ops=False,
                          as_of_utc="2026-12-25T00:00:00Z", keep_releases=2)
        assert owner.execute("SELECT count(*) FROM state.serving_outbox").fetchone() == (0,)
        assert owner.execute("SELECT count(*) FROM state.serving_releases").fetchone() == (2,)
        monkeypatch.setenv("SERVING_OUTBOX_ENABLED", "1")
        rollback_scope(owner, "daily", target_release_id="version-2")
        assert owner.execute("SELECT status, scope_seq FROM state.serving_outbox").fetchone() == ("PENDING", 1)


def test_hourly_flow_lookup_is_bounded_and_release_specific(clean_serving_db, monkeypatch, tmp_path):
    import duckdb

    from src.load.wap import _HOURLY_FLOW_MISMATCHES

    gold = tmp_path / "flow.duckdb"
    seed_fixture_gold_duckdb(gold)
    with duckdb.connect(str(gold)) as db:
        # 50 symbols, including the explicit is_missing row for ZK and zero net flow for BTC.
        for table in ("fact_price_1h", "feature_orderflow_1h", "asset_baseline_7d"):
            db.execute(f"""
                INSERT INTO main_gold.{table}
                SELECT t.* REPLACE ('S' || i AS symbol)
                FROM main_gold.{table} t CROSS JOIN range(48) r(i) WHERE symbol='BTC'
            """)
    with _open_role(monkeypatch, "owner") as owner, _open_role(monkeypatch, "reader") as reader:
        def publish(rid):
            return publish_scope(owner, gold, "hourly", release_id=rid, state_prefix="wap_test_")

        publish("previous")
        for table in ("fact_price_1h", "feature_orderflow_1h"):
            owner.execute(f"ANALYZE state.serving_{table}")
        # The new ID isn't in the table statistics when the audit runs. Bound work
        # across all loops, without depending on a specific plan name or wall clock.
        publish("candidate")
        plan = owner.execute(
            "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + _HOURLY_FLOW_MISMATCHES,
            ("candidate",),
        ).fetchone()[0][0]["Plan"]
        assert plan["Actual Rows"] == 0
        nodes = [plan]
        while nodes:
            node = nodes.pop()
            assert node["Actual Rows"] * node["Actual Loops"] <= 10 * 50 * 24
            nodes.extend(node.get("Plans", []))

        # Offset two quotes by one unit of precision. Totals still match, keys do not.
        with duckdb.connect(str(gold)) as db:
            db.execute("""
                UPDATE main_gold.feature_orderflow_1h
                SET quote_asset_volume = CASE WHEN symbol='BTC' THEN 1000.000000000000000001
                                              ELSE 999.999999999999999999 END
                WHERE symbol IN ('BTC','S0') AND bar_ts=TIMESTAMPTZ '2026-12-24 09:00:00+00'
            """)
        with pytest.raises(AuditFailedError, match="2 missing slot"):
            publish("bad-flow")
        with duckdb.connect(str(gold)) as db:
            db.execute("UPDATE main_gold.feature_orderflow_1h SET quote_asset_volume=1000 WHERE NOT is_missing")
            db.execute("""
                DELETE FROM main_gold.feature_orderflow_1h
                WHERE symbol='BTC' AND bar_ts=TIMESTAMPTZ '2026-12-24 09:00:00+00'
            """)
        # A matching row in another release must never mask an absent row.
        with pytest.raises(AuditFailedError, match="1 missing slot"):
            publish("absent-flow")
        assert reader.execute(
            "SELECT release_id FROM serving.serving_releases WHERE scope='hourly' AND is_current"
        ).fetchone() == ("candidate",)
        assert reader.execute("SELECT count(*) FROM serving.feature_orderflow_1h").fetchone() == (1200,)


def test_hourly_failure_during_pointer_swap_is_atomic(clean_serving_db, monkeypatch, tmp_path):
    from src.load import wap

    monkeypatch.setenv("SERVING_OUTBOX_ENABLED", "1")
    gold = tmp_path / "atomic.duckdb"
    seed_fixture_gold_duckdb(gold)
    with _open_role(monkeypatch, "owner") as owner, _open_role(monkeypatch, "reader") as reader:
        def active():
            return dict(reader.execute("SELECT scope, release_id FROM serving.serving_releases WHERE is_current"))

        def publish():
            return publish_scope(owner, gold, "hourly", state_prefix="wap_test_")

        publish()
        before = active()
        assert set(before) == {"hourly", "ops"}
        seed_fixture_gold_duckdb(
            gold, btc_close=Decimal("99000"), ops_evaluated_at=datetime(2026, 12, 25, 1, tzinfo=UTC)
        )
        enqueue = wap.enqueue_outbox_event

        def fail_after_hourly(conn, **kwargs):
            enqueue(conn, **kwargs)
            assert kwargs["scope"] == "hourly"
            assert active() == before
            raise RuntimeError("interrupted pointer swap")

        with monkeypatch.context() as patch:
            patch.setattr(wap, "enqueue_outbox_event", fail_after_hourly)
            with pytest.raises(RuntimeError, match="interrupted pointer swap"):
                publish()
        assert active() == before
        assert owner.execute("SELECT count(*) FROM state.serving_outbox").fetchone() == (2,)
        assert publish()["status"] == "published"
        after = active()
        assert all(after[scope] != rid for scope, rid in before.items())
        assert publish()["status"] == "already_published"
        assert active() == after
        assert owner.execute("SELECT count(*) FROM state.serving_outbox").fetchone() == (4,)


def test_btc_revisions_and_blocked_gap(clean_serving_db, monkeypatch, tmp_path):
    import duckdb

    gold = tmp_path / "gold.duckdb"
    seed_fixture_gold_duckdb(gold, btc_close=Decimal("100"))
    with _open_role(monkeypatch, "owner") as conn:
        def publish():
            return publish_scope(conn, gold, "hourly", state_prefix="wap_test_", include_ops=False)

        first = publish()["published"]["hourly"]["release_id"]
        assert publish()["status"] == "already_published"
        with duckdb.connect(str(gold)) as db:
            db.execute("DELETE FROM main_gold.fact_price_1h WHERE symbol='BTC' AND hour(bar_ts)=10")
        with pytest.raises(AuditFailedError, match="missing slot"):
            publish()
        assert conn.execute("select release_id from serving.serving_releases "
                            "where scope='hourly' and is_current").fetchone()[0] == first
        seed_fixture_gold_duckdb(gold, btc_close=Decimal("101"))
        publish()
        rollback_scope(conn, "hourly", target_release_id=first)
    with _open_role(monkeypatch, "reader") as reader:
        versions = reader.execute(
            "select close,first_seen_at,available_at from serving.research_point_in_time "
            "where bar_ts=(select min(bar_ts) from serving.research_point_in_time) order by revision_id"
        ).fetchall()
        assert [r[0] for r in versions] == [100, 101, 100]
        assert all(r[1] == versions[0][2] <= r[2] for r in versions)


def test_replay_real_dbt_to_serving(clean_serving_db, monkeypatch, tmp_path):
    from src.ingestion.batch_runner import run
    from src.ingestion.replay import execute_replay
    from src.ingestion.state_store import StateStore
    from tests.unit.test_governance_g1_g4 import _cfg, _hourly_client

    base = datetime(2026, 12, 20, tzinfo=UTC)
    end = base + timedelta(hours=6)
    cfg = _cfg(tmp_path / "lake")
    with _open_role(monkeypatch, "owner") as conn:
        store = StateStore(conn, "g14_")
        store.migrate()
        run(cfg, store, "hourly", end=end, client=_hourly_client({}))
        args = (cfg, store, "binance_ohlcv_1h", ["BTC"], base, end)
        first = execute_replay(*args, layer="all")
        again = execute_replay(*args, layer="all")
        assert first["release_id"] and first["release_id"] == again["release_id"]
        assert conn.execute("select symbol,count(*) from serving.fact_price_1h "
                            "group by symbol order by symbol").fetchall() == [("BTC", 6), ("ETH", 6)]
        assert conn.execute("select count(*) from serving.research_point_in_time").fetchone()[0] == 6
