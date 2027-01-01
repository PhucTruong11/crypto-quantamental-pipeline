"""R29–R36. Only run against disposable CI PostgreSQL, with synthetic exchange data."""
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import httpx
import psycopg
import pyarrow.parquet as pq
import pytest

from src.ingestion import state_store
from src.ingestion.batch_runner import run
from src.ingestion.gap_repair import build_default_repair_fn, run_gap_repair
from src.ingestion.replay import _rebuild
from src.ingestion.state_store import StateStore
from src.load.wap import ensure_serving_schema, publish_scope, rollback_scope
from tests.integration.test_serving_wap_postgres import TEST_PGHOST, _open_role
from tests.unit.test_resilience_v005 import _load_50_cfg, _make_50_asset_client
from tests.unit.test_serving_wap import seed_fixture_gold_duckdb

pytestmark = pytest.mark.skipif(not TEST_PGHOST, reason="Requires disposable PostgreSQL 16")
DS = "binance_ohlcv_1h"
END = datetime(2026, 12, 20, 12, tzinfo=UTC)
SLOT = END - timedelta(hours=6)
GAP = dict(symbol="ETH", venue="binance", interval="1h", dataset=DS, bar_ts=SLOT)


@pytest.fixture
def store(monkeypatch):
    with _open_role(monkeypatch, "owner") as conn:
        yield StateStore(conn, f"r52_{uuid4().hex[:8]}_")


def test_r29_r36_legacy_upgrade_failure_rollback_and_reapplication(store, tmp_path, monkeypatch):
    conn = store.connection
    src = state_store.ROOT / "sql/state"
    table = store.table("ingestion_watermark")
    conn.execute((src / "001_ingestion_state.sql").read_text().replace("{prefix}", store.prefix))
    conn.execute(f"INSERT INTO {table} (symbol,dataset,last_bar_ts,status) VALUES ('BTC',%s,%s,'active')", (DS, SLOT))
    conn.commit()
    # Apply the real migration followed by an injected SQL error in the same transaction.
    sql = tmp_path / "sql/state"
    sql.mkdir(parents=True)
    (sql / "004.sql").write_bytes((src / "004_resilience_gaps_and_dual_watermark.sql").read_bytes())
    (sql / "005.sql").write_text("SELECT 1/0")
    with monkeypatch.context() as patch:
        patch.setattr(state_store, "ROOT", tmp_path)
        with pytest.raises(psycopg.errors.DivisionByZero):
            store.migrate()
    assert conn.execute("SELECT to_regclass(%s)", (store.table("known_gaps"),)).fetchone() == (None,)
    assert not conn.execute("SELECT 1 FROM information_schema.columns WHERE table_schema='state' "
                            "AND table_name=%s AND column_name='complete_watermark'",
                            (store.prefix + "ingestion_watermark",)).fetchone()
    assert store.get_watermark("BTC", DS) == SLOT
    store.migrate()
    assert store.get_complete_watermark("BTC", DS) == SLOT
    store.record_gap(**GAP)
    store.record("first", "ETH", DS, "degraded", 5, {}, observed_watermark=END - timedelta(hours=1))
    store.migrate()
    assert store.get_complete_watermark("ETH", DS) is None
    assert store.earliest_open_gap("ETH", DS) == SLOT
    conn.commit()
    args = ["check", "--state-table-prefix", store.prefix]
    assert state_store._main(args) == 0
    conn.execute(f"UPDATE {table} SET complete_watermark=last_bar_ts WHERE symbol='ETH'")
    conn.commit()
    with pytest.raises(RuntimeError, match="open gap"):
        state_store._main(args)


def test_r30_r33_offline_repair_until_verified_and_rollback(store, tmp_path):
    conn = store.connection
    ensure_serving_schema(conn)
    conn.execute("TRUNCATE state.serving_active_release, state.serving_releases CASCADE")
    conn.commit()
    store.migrate()
    cfg = _load_50_cfg(tmp_path / "lake", store.prefix)
    plan = dict(affected_serving_scopes=["hourly"], layer="all", symbols=["ETH"])
    with _make_50_asset_client(cfg, missing_by_symbol={"ETH": {int(SLOT.timestamp()*1000)}}) as client:
        run(cfg, store, "hourly", end=END, client=client)
    first = _rebuild(cfg, store, plan)
    assert conn.execute("SELECT publish_health FROM serving.release_health WHERE is_current AND scope='hourly'").fetchone() == ("DEGRADED",)
    # Produce a genuine archived response. Simulate a lost Bronze row with Raw intact.
    with _make_50_asset_client(cfg) as client:
        run(cfg, store, "backfill", dataset="binance_1h", start=SLOT, end=SLOT+timedelta(hours=1), client=client)
    part = cfg.lake_root / "bronze" / DS / "dt=2026-12-20" / "part-0.parquet"
    bars = pq.ParquetFile(part).read()
    original = bars.to_pylist()
    assert len(original) == 300
    pq.write_table(bars.filter([r["symbol"] != "ETH" or r["bar_ts"] != SLOT for r in original]), part)
    store.record_gap(**GAP, detected_at=END)
    with httpx.Client(transport=httpx.MockTransport(lambda req: pytest.fail("Unexpected HTTP"))) as offline:
        repair = build_default_repair_fn(cfg, store, client=offline)
        assert run_gap_repair(store, repair_fn=repair)["resolved"] == 1
        assert run_gap_repair(store, repair_fn=repair)["due_gaps"] == 0

    def by_key(rows):
        return {(r["symbol"], r["bar_ts"]): r["close"] for r in rows}

    restored = pq.ParquetFile(part).read().to_pylist()
    assert len(restored) == 300 and by_key(restored) == by_key(original)
    assert store.list_gaps()[0]["detail"]["recovery"] == "BRONZE_RECOVERED"
    # A stale release cannot confirm a missing key. Rebuild at the next scheduled edge.
    with _make_50_asset_client(cfg) as client:
        run(cfg, store, "hourly", end=END + timedelta(hours=1), client=client)
    second = _rebuild(cfg, store, plan)
    detail = store.list_gaps()[0]["detail"]
    assert detail["recovery"] == "SERVING_VERIFIED"
    assert detail["verified_release_id"] == second and detail["verified_close"] == 100
    key = "SELECT close FROM serving.fact_price_1h WHERE symbol='ETH' AND bar_ts=%s"
    assert conn.execute(key, (SLOT,)).fetchall() == [(100,)]
    rollback_scope(conn, "hourly", target_release_id=first, reason="isolated recovery drill")
    assert conn.execute(key, (SLOT,)).fetchall() == []
    with pytest.raises(ValueError, match="only PUBLISHED"):
        rollback_scope(conn, "hourly", target_release_id=second, reason="do not reactivate a rolled-back release")
    with _make_50_asset_client(cfg) as client:
        run(cfg, store, "hourly", end=END + timedelta(hours=2), client=client)
    third = _rebuild(cfg, store, plan)
    assert third and third not in {first, second}
    assert conn.execute(key, (SLOT,)).fetchall() == [(100,)]


def test_r31_r32_partial_repair_preserves_failed_scheduled_coverage(store, tmp_path):
    conn = store.connection
    ensure_serving_schema(conn)
    store.migrate()
    cfg = _load_50_cfg(tmp_path / "lake", store.prefix)
    missing = {a["symbol"]: {int(SLOT.timestamp()*1000)} for a in cfg.universe[1:7]}
    with _make_50_asset_client(cfg, missing_by_symbol=missing) as client:
        report = run(cfg, store, "hourly", end=END, client=client)
    one = next(iter(missing))
    first = store.list_gaps()[0]["first_detected_at"]
    with _make_50_asset_client(cfg) as client:
        repair = build_default_repair_fn(cfg, store, client=client)
        def partial(gap):
            if gap["symbol"] != one:
                raise ValueError("invalid archive")
            return repair(gap)

        counts = run_gap_repair(store, now_utc=first + timedelta(minutes=90), repair_fn=partial)
    assert sum(a.get("error") == "ValueError" for a in counts["actions"]) == 5
    assert counts["resolved"] == 1 and counts["retrying"] == 5
    assert conn.execute("SELECT latest_run_id, latest_health_state, latest_coverage_pct, healthy_tasks, "
                        "configured_tasks, open_gaps_total FROM serving.ingestion_health").fetchone() == (
                            report["run_id"], "FAILED", 88, 44, 50, 5)
    for age, next_age in [(3, 6), (6, 24), (24, None)]:
        for gap in store.list_gaps(status="RETRYING"):
            assert gap["next_retry_at"] == gap["first_detected_at"] + timedelta(hours=age)
        result = run_gap_repair(store, now_utc=first + timedelta(hours=age, minutes=5),
                                repair_fn=lambda _: False)
        assert result["escalated" if next_age is None else "retrying"] == 5
    assert len(store.list_gaps(status="MANUAL_REVIEW")) == 5


def test_r33_daily_recovery_distinguishes_venues_and_dates(store, tmp_path):
    conn = store.connection
    ensure_serving_schema(conn)
    conn.execute("TRUNCATE state.serving_active_release, state.serving_releases CASCADE")
    store.migrate()
    gold = tmp_path / "daily.duckdb"
    seed_fixture_gold_duckdb(gold)
    day = datetime(2026, 12, 24, tzinfo=UTC)
    for venue, bar in [("binance", day), ("okx", day), ("okx", day - timedelta(days=1))]:
        key = dict(symbol="ZK", venue=venue, interval="1d", bar_ts=bar)
        store.record_gap(**key, dataset=f"{venue}_ohlcv_1d")
        store.resolve_gap(**key)
    result = publish_scope(conn, gold, "daily", state_prefix=store.prefix, include_ops=False)
    release = result["published"]["daily"]["release_id"]
    details = {(g["venue"], g["bar_ts"]): g["detail"] for g in store.list_gaps()}
    assert details["binance", day]["verified_close"] == 0.25
    assert details["okx", day]["verified_close"] == 0.255
    assert details["okx", day]["verified_release_id"] == release
    assert details["okx", day - timedelta(days=1)]["recovery"] == "BRONZE_RECOVERED"
