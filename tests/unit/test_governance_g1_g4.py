"""G1-G4 Data Governance tests: append-only task tracking, stuck detection and selective replay."""
from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import os
from pathlib import Path
import time

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.common.config import PipelineConfig
from src.ingestion.batch_runner import InjectedFault, run
from src.ingestion.replay import execute_replay, plan_replay, resolve_datasets, validate_replay_window
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA
from src.ingestion.state_store import StateStore, airflow_context, summarize_attempt_rows
from src.providers.market import HOUR


class TrackingMemoryState:
    """In-memory StateStore implementing G1-G4 append-only events and replay ledger."""

    def __init__(self):
        self.marks: dict[tuple[str, str], datetime] = {}
        self.tasks: list[tuple[str, str, str]] = []
        self.runs: dict[str, str] = {}
        self.selections, self.snapshots, self.seen = [], {}, set()
        self.events: list[dict[str, object]] = []
        self.replays: dict[str, dict[str, object]] = {}
        self._event_seq = 0

    def acquire(self, root):
        pass

    def release(self):
        pass

    def begin(self, run_id):
        self.runs[run_id] = "running"

    def activate_universe(self, snapshot, run_id):
        from src.ingestion.universe import membership_changes

        version = snapshot["version"]
        current = {a["symbol"] for a in snapshot["assets"]}
        previous = (
            {a["symbol"] for a in self.snapshots[self.selections[-1]["universe_version"]]["assets"]}
            if self.selections
            else set()
        )
        changes = membership_changes(previous, current, self.seen)
        if not self.selections or self.selections[-1]["universe_version"] != version:
            self.snapshots[version] = snapshot
            self.selections.append({
                "selection_seq": len(self.selections) + 1,
                "universe_version": version,
                "effective_from": datetime.now(UTC).isoformat(),
                "selected_by_run": run_id,
            })
            self.seen |= current
        return self.selections[-1] | changes

    def finish(self, run_id, report):
        self.runs[run_id] = report["status"]

    def get_watermark(self, symbol, dataset):
        return self.marks.get((symbol, dataset))

    def record(self, run_id, symbol, dataset, status, rows, detail, watermark=None):
        self.tasks.append((symbol, dataset, status))
        if watermark is not None and status == "ok":
            self.marks[symbol, dataset] = max(watermark, self.marks.get((symbol, dataset), watermark))

    def append_task_event(self, **kwargs) -> int:
        self._event_seq += 1
        ctx = airflow_context()
        ev = {
            "event_id": self._event_seq,
            "dag_id": ctx["dag_id"],
            "dag_run_id": ctx["dag_run_id"],
            "airflow_task_id": ctx["airflow_task_id"],
            "attempt_no": ctx["attempt_no"],
            **kwargs,
        }
        if ev.get("attempt_no") is None:
            ev["attempt_no"] = ctx["attempt_no"]
        self.events.append(ev)
        return self._event_seq

    def link_release(self, run_id: str, release_id: str) -> int:
        updated = 0
        for ev in self.events:
            if ev["run_id"] == run_id:
                ev["release_id"] = release_id
                updated += 1
        return updated

    def record_replay_run(self, **kwargs) -> None:
        self.replays[kwargs["replay_id"]] = dict(kwargs)


def _hourly_client(prices_by_hour: dict[int, str], assets=None):
    """Mock Binance 1H client returning deterministic prices per UTC hour epoch ms."""
    assets = assets or [
        {"symbol": "BTC", "binance_symbol": "BTCUSDT"},
        {"symbol": "ETH", "binance_symbol": "ETHUSDT"},
    ]

    def handle(request):
        path, params = request.url.path, request.url.params
        if path.endswith("exchangeInfo"):
            body = {
                "symbols": [
                    {"symbol": a["binance_symbol"], "status": "TRADING", "baseAsset": a["symbol"], "quoteAsset": "USDT"}
                    for a in assets
                ]
            }
        elif path.endswith("klines"):
            start_ms, end_ms = int(params["startTime"]), int(params["endTime"])
            sym = params["symbol"]
            body = []
            for t in range(start_ms, end_ms + 1, HOUR):
                default_p = "100" if sym == "BTCUSDT" else "50"
                p = prices_by_hour.get(t, default_p) if sym == "BTCUSDT" else default_p
                body.append([t, p, p, p, p, "1", t + HOUR - 1, p, 1, "0", "0", "0"])
        else:
            body = []
        return httpx.Response(200, json=body)

    return httpx.Client(transport=httpx.MockTransport(handle))


def _cfg(tmp_path: Path, symbols: str = "BTC,ETH") -> PipelineConfig:
    cfg = PipelineConfig.load(symbols, str(tmp_path), "g14_")
    values = {
        **cfg.values,
        "windows": {**cfg.values["windows"], "hourly_init_hours": 6, "hourly_lookback_hours": 2},
    }
    return replace(cfg, values=values)


def test_g1_g2_append_only_retries_preserve_failure_and_avoid_double_counting(tmp_path, monkeypatch):
    cfg = _cfg(tmp_path, "BTC")
    state = TrackingMemoryState()
    end = datetime(2026, 12, 20, 6, 0, tzinfo=UTC)

    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "crypto_quant_batch_hourly")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "scheduled__2026-12-20T06:05:00Z")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "ingest_hourly")
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "1")

    with pytest.raises(InjectedFault, match="before_commit"):
        run(cfg, state, "hourly", end=end, client=_hourly_client({}), fault="before_commit")

    # Attempt 1 must leave an immutable failed event with error_code and manifest_ref.
    assert any(e["status"] == "failed" and e["attempt_no"] == 1 and e["error_code"] == "INJECTED_FAULT" for e in state.events)

    # Retry attempt 2 succeeds on the same Airflow dag_run_id.
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "2")
    report = run(cfg, state, "hourly", end=end, client=_hourly_client({}))
    assert report["status"] == "completed"
    state.link_release(report["run_id"], "hourly-20261220T060000Z-abc123")

    summary = summarize_attempt_rows(state.events)
    key = ("scheduled__2026-12-20T06:05:00Z", "binance_ohlcv_1h", "BTC")
    assert summary[key]["latest_status"] == "success"
    assert summary[key]["failed_attempts"] == [1]
    assert summary[key]["total_attempts"] == 2
    assert summary[key]["rows_received"] == 6
    # Attempt 1 wrote rows to Bronze before failing commit, so attempt 2 saw them already present -> no double count.
    assert summary[key]["rows_written"] <= 6
    assert summary[key]["release_id"] == "hourly-20261220T060000Z-abc123"
    assert str(summary[key]["manifest_ref"]).endswith("/manifest.jsonl")


def test_g3_g4_btc_1h_missing_middle_hour_late_revision_and_idempotent_replay(tmp_path):
    cfg = _cfg(tmp_path, "BTC,ETH")
    state = TrackingMemoryState()
    base = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=6)

    # 1. Initial capture of BTC & ETH over [00:00Z, 06:00Z) at price=100 for BTC, 50 for ETH.
    r1 = run(cfg, state, "hourly", end=end, client=_hourly_client({}))
    assert r1["status"] == "completed"
    assert state.get_watermark("BTC", "binance_ohlcv_1h") == base + timedelta(hours=5)

    # 2. Simulate a late-arriving revision for BTC at 03:00Z (100 -> 105) captured in a later Raw archive.
    time.sleep(0.02)
    h3_ms = int((base + timedelta(hours=3)).timestamp() * 1000)
    r2 = run(cfg, state, "hourly", end=end, client=_hourly_client({h3_ms: "105"}))
    assert r2["status"] == "completed"

    # 3. Simulate missing middle hour (delete BTC 02:00Z and revert BTC 03:00Z back to 100 in Bronze,
    #    keeping Raw archives intact, to test both gap repair and late-revision recovery).
    part = cfg.lake_root / "bronze" / "binance_ohlcv_1h" / "dt=2026-12-20" / "part-0.parquet"
    original_rows = pq.ParquetFile(part).read().to_pylist()
    tampered = []
    for row in original_rows:
        ts = row["bar_ts"].astimezone(UTC)
        if row["symbol"] == "BTC" and ts == base + timedelta(hours=2):
            continue  # drop middle hour 02:00Z
        if row["symbol"] == "BTC" and ts == base + timedelta(hours=3):
            row = {**row, "close": Decimal("100"), "open": Decimal("100"), "high": Decimal("100"), "low": Decimal("100"),
                   "_ingested_at": base}  # older receipt so newer 105 archive wins cleanly
        tampered.append(row)
    pq.write_table(pa.Table.from_pylist(tampered, schema=CANDLE_ARROW_SCHEMA), part, compression="zstd")

    # 4. G3 Dry-run plan for ONLY BTC over [02:00Z, 04:00Z): must detect missing 02:00Z, Raw coverage, 0 writes.
    w_start = base + timedelta(hours=2)
    w_end = base + timedelta(hours=4)
    dry = execute_replay(cfg, None, "binance_ohlcv_1h", ["BTC"], w_start, w_end, layer="raw-to-bronze", dry_run=True)
    assert dry["dry_run"] is True and dry["status"] == "planned"
    plan = dry["plan"]
    assert plan["missing_slots_total"] == 1
    assert plan["per_symbol"]["BTC"]["missing_slots"] == [(base + timedelta(hours=2)).isoformat()]
    assert plan["requires_api"] is False
    assert len(plan["raw_archives"]) == 2
    assert "fact_price_1h" in plan["affected_models"]
    assert "hourly" in plan["affected_serving_scopes"]

    # 5. G4 First selective replay execution (BTC only, [02:00Z, 04:00Z), layer=all with atomic publish hook).
    published = []
    res1 = execute_replay(
        cfg, state, "binance_ohlcv_1h", ["BTC"], w_start, w_end,
        layer="all",
        publish_fn=lambda p: published.append(p["dataset"]) or "hourly-replay-rel-1",
    )
    assert res1["status"] == "completed"
    assert res1["release_id"] == "hourly-replay-rel-1"
    assert published == ["binance_ohlcv_1h"]
    # Watermark must NOT regress from 05:00Z even though replay window ended at 04:00Z!
    assert state.get_watermark("BTC", "binance_ohlcv_1h") == base + timedelta(hours=5)

    # Verify BTC 02:00Z restored, BTC 03:00Z has late revision close=105, and ETH untouched.
    after1 = {(r["symbol"], r["bar_ts"].astimezone(UTC)): r["close"] for r in pq.ParquetFile(part).read().to_pylist()}
    assert after1[("BTC", base + timedelta(hours=2))] == Decimal("100")
    assert after1[("BTC", base + timedelta(hours=3))] == Decimal("105")
    assert after1[("ETH", base + timedelta(hours=2))] == Decimal("50")

    # 6. G4 Idempotency: second identical replay yields IDENTICAL checksum, prices, keys and 0 changed rows!
    res2 = execute_replay(cfg, state, "binance_ohlcv_1h", ["BTC"], w_start, w_end, layer="raw-to-bronze")
    assert res2["window_checksum_sha256"] == res1["window_checksum_sha256"]
    assert res2["merge_counts"]["BTC"].get("inserted", 0) == 0
    assert res2["merge_counts"]["BTC"].get("changed", 0) == 0
    assert state.get_watermark("BTC", "binance_ohlcv_1h") == base + timedelta(hours=5)


def test_g3_guardrails_block_unapproved_windows_and_bad_args(tmp_path):
    cfg = _cfg(tmp_path, "BTC")
    now = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)
    assert resolve_datasets("okx", None) == ["okx_ohlcv_1d"]
    assert resolve_datasets(None, "binance_ohlcv_1h") == ["binance_ohlcv_1h"]

    with pytest.raises(ValueError, match="exceeding approved cap"):
        validate_replay_window("binance_ohlcv_1h", now - timedelta(hours=200), now, now=now)
    # Explicit operator override allows large window when aligned and closed.
    assert len(validate_replay_window("binance_ohlcv_1h", now - timedelta(hours=200), now, allow_large_window=True, now=now)) == 200

    with pytest.raises(ValueError, match="future"):
        validate_replay_window("binance_ohlcv_1h", now, now + timedelta(hours=1), now=now)
    with pytest.raises(ValueError, match="Unknown symbols"):
        plan_replay(cfg, "binance_ohlcv_1h", ["NONEXISTENT"], now - timedelta(hours=2), now, now=now)


def test_g4_failed_downstream_publish_records_failed_replay_without_release_link(tmp_path):
    cfg = _cfg(tmp_path, "BTC")
    state = TrackingMemoryState()
    base = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    run(cfg, state, "hourly", end=base + timedelta(hours=6), client=_hourly_client({}))

    def failing_publish(_plan):
        raise RuntimeError("WAP audit parity failed")

    with pytest.raises(RuntimeError, match="WAP audit parity failed"):
        execute_replay(
            cfg, state, "binance_ohlcv_1h", ["BTC"],
            base + timedelta(hours=2), base + timedelta(hours=4),
            layer="all", publish_fn=failing_publish,
        )
    latest_replay = list(state.replays.values())[-1]
    assert latest_replay["status"] == "failed"
    assert latest_replay.get("release_id") is None
    assert [e["status"] for e in state.events if e["run_id"].startswith("replay-")] == ["running", "failed"]


@pytest.mark.skipif(not os.environ.get("CRYPTO_QUANT_TEST_PGHOST"), reason="Requires disposable PostgreSQL 16")
def test_g1_g2_postgres_state_store_append_only_and_stuck_detection(tmp_path, monkeypatch):
    from infra.runtime.db import connect

    monkeypatch.setenv("PGHOST", os.environ["CRYPTO_QUANT_TEST_PGHOST"])
    monkeypatch.setenv("PGPORT", os.environ.get("CRYPTO_QUANT_TEST_PGPORT", "5432"))
    monkeypatch.setenv("PGDATABASE", "crypto_quant_dev")
    monkeypatch.setenv("PGUSER", "crypto_quant_owner")
    monkeypatch.setenv("PGPASSWORD", os.environ.get("CRYPTO_QUANT_TEST_OWNER_PASSWORD", "ci-owner-only"))

    lake = tmp_path / "lake"
    lake.mkdir()
    with connect("owner") as conn:
        store = StateStore(conn, prefix="g12test_")
        store.migrate()
        store.acquire(lake)
        try:
            old_start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
            store.append_task_event(
                run_id="run-stuck", source="binance", dataset="binance_ohlcv_1h", symbol="BTC",
                status="running", attempt_no=1, started_at=old_start,
            )
            stuck = store.detect_stuck_tasks(max_age_seconds=600, now=old_start + timedelta(minutes=20))
            assert len(stuck) == 1 and stuck[0]["run_id"] == "run-stuck"

            # Completing attempt 1 clears it from stuck detection while preserving both rows in append-only log.
            store.append_task_event(
                run_id="run-stuck", source="binance", dataset="binance_ohlcv_1h", symbol="BTC",
                status="success", attempt_no=1, started_at=old_start,
                finished_at=old_start + timedelta(seconds=3), duration_ms=3000,
                rows_received=6, rows_written=6,
            )
            assert store.detect_stuck_tasks(max_age_seconds=600, now=old_start + timedelta(minutes=20)) == []
            events = store.list_task_events(run_id="run-stuck")
            assert [e["status"] for e in events] == ["running", "success"]
            assert store.link_release("run-stuck", "hourly-rel-pg-1") == 2
        finally:
            store.release()
