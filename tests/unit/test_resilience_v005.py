"""v0.0.5 Pipeline Reliability & Resilience (R11-R20) acceptance tests.

Covers all 10 resilience scenarios:
1. 1/50 symbol missing candle -> 49/50 update (DEGRADED, exit 0)
2. 5/50 symbols missing candle (90%) -> DEGRADED allowed
3. 6/50 symbols missing candle (88% < 90%) -> FAILED, blocked (exit 2)
4. 30h persistent gap -> observed_watermark advances, fetch window stays bounded, complete_watermark pinned
5. Late candle arrives -> selective gap repair resolves gap and advances complete_watermark
6. Double replay -> idempotent, zero duplicates
7. Delisted symbol -> isolated, does not stall other 49 symbols
8. DB disconnect -> /api/ready returns 503 while /api/health returns 200; Caddy blocks /metrics
9. Calendar RANGE windows (R16), separated RANKED/PARTIAL (R17), Binance listed_at, 90d quarantine pruning (R19)
10. Real PostgreSQL 16 verification of state.known_gaps, dual watermarks, migrate(), and 007_release_health.sql
"""
from __future__ import annotations

import json
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import httpx
import pytest
from fastapi.testclient import TestClient

from src.common.config import PipelineConfig
from src.ingestion.audit import audit_lake
from src.ingestion.batch_runner import make_context, run
from src.ingestion.gap_repair import (
    build_default_repair_fn,
    classify_gap_escalation,
    run_gap_repair,
    verify_bar_in_bronze,
)
from src.ingestion.state_store import StateStore
from src.ingestion.validator import validate_candles
from src.load.wap import ensure_serving_schema, publish_scope
from src.ops.maintenance import prune_quarantine
from src.ops.quality_governance import evaluate_quality_gate
from src.providers.market import DAY, HOUR
from web.backend import main as web_main

ROOT = Path(__file__).resolve().parents[2]


class InMemoryResilienceState:
    """In-memory StateStore double implementing v0.0.5 dual watermarks + Gap Registry."""

    def __init__(self):
        self.prefix = ""
        self.marks: dict[tuple[str, str], datetime] = {}
        self.observed: dict[tuple[str, str], datetime] = {}
        self.complete: dict[tuple[str, str], datetime | None] = {}
        self.wm_status: dict[tuple[str, str], str] = {}
        self.gaps: dict[tuple[str, str, str, datetime], dict[str, object]] = {}
        self.events: list[dict[str, object]] = []
        self.run_statuses: dict[str, str] = {}
        self.universe_version = None

    def acquire(self, lake_root, *, auto_migrate=True):
        id_file = Path(lake_root) / ".lake-id"
        if not id_file.exists():
            id_file.write_text("0" * 32, encoding="utf-8")

    def begin(self, run_id):
        self.run_statuses[run_id] = "running"

    def activate_universe(self, snapshot, run_id):
        self.universe_version = snapshot["version"]
        return {"selection_seq": 1, "universe_version": snapshot["version"], "added": [], "removed": []}

    def get_watermark(self, symbol, dataset):
        return self.marks.get((symbol, dataset))

    def get_observed_watermark(self, symbol, dataset):
        return self.observed.get((symbol, dataset), self.marks.get((symbol, dataset)))

    def get_complete_watermark(self, symbol, dataset):
        return self.complete.get((symbol, dataset))

    def record(self, run_id, symbol, dataset, status, rows, detail, watermark=None, *,
               observed_watermark=None, complete_watermark=None):
        key = (symbol, dataset)
        if status in {"stale", "delisted"}:
            self.wm_status[key] = status
            return
        if status == "ok" and (watermark or observed_watermark or complete_watermark):
            obs = observed_watermark or watermark or complete_watermark
            comp = complete_watermark or watermark or obs
            self.observed[key] = max(self.observed.get(key, obs), obs)
            prev_c = self.complete.get(key)
            self.complete[key] = max(prev_c, comp) if prev_c is not None else comp
            self.marks[key] = self.complete[key]
            self.wm_status[key] = "active"
        elif status == "degraded" and (observed_watermark or complete_watermark):
            obs = observed_watermark or complete_watermark
            self.observed[key] = max(self.observed.get(key, obs), obs)
            if complete_watermark is not None:
                prev_c = self.complete.get(key)
                self.complete[key] = max(prev_c, complete_watermark) if prev_c is not None else complete_watermark
                self.marks[key] = self.complete[key]
            elif key not in self.marks:
                self.marks[key] = obs
                self.complete[key] = None
            self.wm_status[key] = "degraded"

    def record_gap(self, *, symbol, venue, interval, dataset, bar_ts, reason="missing_candle",
                   detected_at=None, next_retry_at=None, detail=None):
        key = (symbol, venue, interval, bar_ts)
        now_ts = detected_at or datetime.now(UTC)
        existing = self.gaps.get(key)
        if existing and existing["status"] != "RESOLVED":
            existing["last_checked_at"] = now_ts
            existing["reason"] = reason
            return
        self.gaps[key] = {
            "symbol": symbol, "venue": venue, "interval": interval, "dataset": dataset,
            "bar_ts": bar_ts, "first_detected_at": now_ts, "last_checked_at": now_ts,
            "retry_count": 0, "next_retry_at": next_retry_at or (now_ts + timedelta(hours=1)),
            "reason": reason, "status": "DETECTED", "resolved_at": None, "detail": detail or {},
        }

    def mark_gap_retrying(self, *, symbol, venue, interval, bar_ts, next_retry_at, reason=None, now=None):
        g = self.gaps[(symbol, venue, interval, bar_ts)]
        g["retry_count"] = int(g["retry_count"]) + 1
        g["status"] = "RETRYING"
        g["next_retry_at"] = next_retry_at
        g["last_checked_at"] = now or datetime.now(UTC)
        if reason:
            g["reason"] = reason
        return int(g["retry_count"])

    def resolve_gap(self, *, symbol, venue, interval, bar_ts, resolved_at=None, reason=None):
        g = self.gaps.get((symbol, venue, interval, bar_ts))
        if not g or g["status"] == "RESOLVED":
            return False
        g["status"] = "RESOLVED"
        g["resolved_at"] = resolved_at or datetime.now(UTC)
        g["next_retry_at"] = None
        if reason:
            g["reason"] = reason
        return True

    def escalate_gap(self, *, symbol, venue, interval, bar_ts, status, reason, now=None):
        g = self.gaps[(symbol, venue, interval, bar_ts)]
        g["status"] = status
        g["reason"] = reason
        g["next_retry_at"] = None
        g["last_checked_at"] = now or datetime.now(UTC)
        return True

    def list_gaps(self, *, status=None, symbol=None, dataset=None, due_before=None, limit=500):
        statuses = {status} if isinstance(status, str) else (set(status) if status else None)
        out = []
        for g in self.gaps.values():
            if statuses and g["status"] not in statuses:
                continue
            if symbol and g["symbol"] != symbol:
                continue
            if dataset and g["dataset"] != dataset:
                continue
            if due_before and (g["next_retry_at"] is None or g["next_retry_at"] > due_before):
                continue
            out.append(g)
        return sorted(out, key=lambda r: (r["bar_ts"], r["symbol"]))[:limit]

    def earliest_open_gap(self, symbol, dataset):
        opens = [g["bar_ts"] for g in self.gaps.values()
                 if g["symbol"] == symbol and g["dataset"] == dataset
                 and g["status"] in {"DETECTED", "RETRYING", "MANUAL_REVIEW"}]
        return min(opens) if opens else None

    def append_task_event(self, **kwargs):
        self.events.append(kwargs)
        return len(self.events)

    def finish(self, run_id, report):
        self.run_statuses[run_id] = report["status"]

    def release(self):
        pass


def _kline(ts_ms: int, close: float = 100.0) -> list:
    return [
        ts_ms, f"{close:.2f}", f"{close + 1:.2f}", f"{close - 1:.2f}", f"{close:.2f}",
        "10.0", ts_ms + HOUR - 1, "1000.0", 25, "5.0", "500.0", "0",
    ]


def _make_50_asset_client(
    cfg: PipelineConfig,
    *,
    missing_by_symbol: dict[str, set[int]] | None = None,
    delisted_symbols: set[str] | None = None,
) -> httpx.Client:
    missing_by_symbol = missing_by_symbol or {}
    delisted_symbols = delisted_symbols or set()
    by_pair = {a["binance_symbol"]: a["symbol"] for a in cfg.universe}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v3/exchangeInfo":
            symbols = [
                {
                    "symbol": a["binance_symbol"],
                    "status": "BREAK" if a["symbol"] in delisted_symbols else "TRADING",
                    "baseAsset": a["symbol"],
                    "quoteAsset": "USDT",
                }
                for a in cfg.universe
            ]
            return httpx.Response(200, json={"symbols": symbols})
        if request.url.path == "/api/v3/klines":
            pair = request.url.params["symbol"]
            sym = by_pair[pair]
            start_ms = int(request.url.params["startTime"])
            end_ms = int(request.url.params["endTime"]) + 1
            omit = missing_by_symbol.get(sym, set())
            rows = [_kline(t) for t in range(start_ms, end_ms, HOUR) if t not in omit]
            return httpx.Response(200, json=rows)
        raise AssertionError(f"Unexpected URL {request.url}")

    return httpx.Client(transport=httpx.MockTransport(handler))


def _load_50_cfg(tmp_path: Path, prefix: str = "") -> PipelineConfig:
    cfg = PipelineConfig.load(None, str(tmp_path), prefix)
    cfg.values["windows"]["hourly_init_hours"] = 6
    cfg.values["windows"]["hourly_lookback_hours"] = 2
    cfg.values["providers"]["max_workers"] = 4
    return cfg


def test_50_symbols_degraded_thresholds_and_delisted_isolation(tmp_path: Path):
    """Verify 50/50 HEALTHY, 49/50 & 45/50 DEGRADED, 44/50 FAILED, and delisted isolation."""
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    gap_ms = int(datetime(2026, 12, 20, 9, 0, tzinfo=UTC).timestamp()) * 1000

    # 1. 1/50 missing ETH candle -> 49/50 DEGRADED (98% >= 90%), publish allowed, gap tracked.
    lake1 = tmp_path / "case1"
    cfg1 = _load_50_cfg(lake1)
    state1 = InMemoryResilienceState()
    with _make_50_asset_client(cfg1, missing_by_symbol={"ETH": {gap_ms}}) as client:
        r1 = run(cfg1, state1, job="hourly", end=end, client=client)
    assert r1["health_state"] == "DEGRADED"
    assert r1["status"] == "degraded"
    assert r1["publish_allowed"] is True
    assert r1["coverage"]["healthy_tasks"] == 49
    assert r1["coverage"]["degraded_symbols"] == ["ETH"]
    assert len(state1.list_gaps(status="DETECTED", symbol="ETH")) == 1
    assert state1.get_observed_watermark("ETH", "binance_ohlcv_1h") == datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    assert state1.get_complete_watermark("ETH", "binance_ohlcv_1h") == datetime(2026, 12, 20, 8, 0, tzinfo=UTC)

    # 2. 5/50 missing (90% exactly) -> still DEGRADED & allowed.
    lake2 = tmp_path / "case2"
    cfg2 = _load_50_cfg(lake2)
    five = [a["symbol"] for a in cfg2.universe if a["symbol"] != "BTC"][:5]
    state2 = InMemoryResilienceState()
    with _make_50_asset_client(cfg2, missing_by_symbol={s: {gap_ms} for s in five}) as client:
        r2 = run(cfg2, state2, job="hourly", end=end, client=client)
    assert r2["health_state"] == "DEGRADED"
    assert r2["publish_allowed"] is True
    assert r2["coverage"]["healthy_tasks"] == 45

    # 3. 6/50 missing (88% < 90%) -> FAILED & publish blocked!
    lake3 = tmp_path / "case3"
    cfg3 = _load_50_cfg(lake3)
    six = [a["symbol"] for a in cfg3.universe if a["symbol"] != "BTC"][:6]
    state3 = InMemoryResilienceState()
    with _make_50_asset_client(cfg3, missing_by_symbol={s: {gap_ms} for s in six}) as client:
        r3 = run(cfg3, state3, job="hourly", end=end, client=client)
    assert r3["health_state"] == "FAILED"
    assert r3["status"] == "partial"
    assert r3["publish_allowed"] is False
    assert r3["coverage"]["healthy_tasks"] == 44

    # 4. Delisted symbol does NOT stall the other 49 symbols.
    lake4 = tmp_path / "case4"
    cfg4 = _load_50_cfg(lake4)
    delisted_sym = [a["symbol"] for a in cfg4.universe if a["symbol"] not in {"BTC", "ETH"}][0]
    state4 = InMemoryResilienceState()
    with _make_50_asset_client(cfg4, delisted_symbols={delisted_sym}) as client:
        r4 = run(cfg4, state4, job="hourly", end=end, client=client)
    assert r4["health_state"] == "DEGRADED"
    assert r4["publish_allowed"] is True
    assert r4["coverage"]["delisted_symbols"] == [delisted_sym]
    assert state4.wm_status[(delisted_sym, "binance_ohlcv_1h")] == "delisted"


def test_persistent_30h_gap_keeps_window_bounded_and_recovers_idempotently(tmp_path: Path):
    """30h gap advances observed_watermark so fetch window never grows unbounded; late arrival heals."""
    cfg = _load_50_cfg(tmp_path)
    state = InMemoryResilienceState()
    t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    gap_dt = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
    gap_ms = int(gap_dt.timestamp()) * 1000

    # Initial run detects gap at 09:00Z.
    with _make_50_asset_client(cfg, missing_by_symbol={"ETH": {gap_ms}}) as client:
        r0 = run(cfg, state, job="hourly", end=t0, client=client)
    assert r0["health_state"] == "DEGRADED"
    assert state.get_complete_watermark("ETH", "binance_ohlcv_1h") == datetime(2026, 12, 20, 8, 0, tzinfo=UTC)

    # Simulate 30 hours forward with 09:00Z still missing: fetch window stays constant (lookback+2h), never 30+h!
    t_30h = t0 + timedelta(hours=30)
    for step_h in range(1, 31):
        cur_end = t0 + timedelta(hours=step_h)
        ctx = make_context(cfg, state, "hourly", cur_end)
        eth_start_ms, eth_end_ms = ctx["asset_windows"]["ETH"]["binance_1h"]
        span_hours = (eth_end_ms - eth_start_ms) // HOUR
        assert span_hours == cfg.values["windows"]["hourly_lookback_hours"] + 2
        # Advance observed_watermark via normal hourly bar arrival while keeping 09:00Z open.
        state.record(
            f"sim-{step_h}", "ETH", "binance_ohlcv_1h", "degraded", 1, {},
            observed_watermark=cur_end - timedelta(hours=1), complete_watermark=None,
        )
    assert state.get_observed_watermark("ETH", "binance_ohlcv_1h") == t_30h - timedelta(hours=1)
    assert state.get_complete_watermark("ETH", "binance_ohlcv_1h") == datetime(2026, 12, 20, 8, 0, tzinfo=UTC)

    # Gap repair escalation: 3 retries never auto-mark CONFIRMED_UNAVAILABLE; >=24h escalates to MANUAL_REVIEW.
    assert classify_gap_escalation(t0, t0 + timedelta(hours=4))["severity"] == "warning"
    assert classify_gap_escalation(t0, t0 + timedelta(hours=7))["severity"] == "critical"
    assert classify_gap_escalation(t0, t0 + timedelta(hours=25))["escalate"] is True

    # Now source returns the missing 09:00Z bar -> repair resolves gap and advances complete_watermark!
    repaired = run_gap_repair(
        state,
        now_utc=datetime.now(UTC) + timedelta(hours=2),
        repair_fn=lambda g: g["symbol"] == "ETH" and g["bar_ts"] == gap_dt,
    )
    assert repaired["resolved"] == 1
    assert state.earliest_open_gap("ETH", "binance_ohlcv_1h") is None
    assert state.get_complete_watermark("ETH", "binance_ohlcv_1h") == state.get_observed_watermark("ETH", "binance_ohlcv_1h")

    # Double replay of the same window -> idempotent, zero duplicate keys!
    with _make_50_asset_client(cfg) as client:
        run(cfg, state, job="backfill", dataset="binance_1h",
            start=gap_dt - timedelta(hours=1), end=gap_dt + timedelta(hours=2), client=client)
        run(cfg, state, job="backfill", dataset="binance_1h",
            start=gap_dt - timedelta(hours=1), end=gap_dt + timedelta(hours=2), client=client)
    audit = audit_lake(tmp_path)
    assert audit["binance_ohlcv_1h"]["duplicate_keys"] == 0


def test_binance_listed_at_prevents_false_prelisting_gaps():
    """Binance listed_at (onboardDate) excludes pre-listing bars just like OKX."""
    asset = {"symbol": "NEWCOIN"}
    start = int(datetime(2026, 12, 1, 0, 0, tzinfo=UTC).timestamp()) * 1000
    listed = int(datetime(2026, 12, 3, 0, 0, tzinfo=UTC).timestamp()) * 1000
    end = int(datetime(2026, 12, 5, 0, 0, tzinfo=UTC).timestamp()) * 1000
    meta = {
        "received_at": datetime(2026, 12, 5, 1, 0, tzinfo=UTC).isoformat(),
        "run_id": "r1", "body_sha256": "abc", "business_raw_file": "raw/f.json",
    }
    records = [
        ([t, "1", "2", "1", "1.5", "10", t + DAY - 1, "15", 5, "5", "7.5", "0"], meta)
        for t in range(listed, end, DAY)
    ]
    rows, rejected, profile = validate_candles(asset, "binance", "1d", records, start, end, listed_at=listed)
    assert len(rows) == 2 and not rejected
    assert profile["pre_listing_bars"] == 2
    assert profile["unexpected_gap_count"] == 0
    assert profile["publication_status"] == "ok"


def test_wap_quality_gate_three_state_and_btc_benchmark_guard():
    """Verify HEALTHY / DEGRADED / FAILED quality gate including BTC daily benchmark guard."""
    # 49/50 degraded allowed
    g_deg = evaluate_quality_gate(
        scope="hourly",
        completeness_result={"passed": False, "counts": {"missing": 1}, "missing_keys": [{"symbol": "ETH", "missing": 1}]},
        symbol_coverage={"healthy_symbols": 49, "total_symbols": 50, "coverage_pct": 98.0,
                         "degraded_symbols": ["ETH"], "benchmark_ok": True, "consistency_ok": True},
    )
    assert g_deg["publish_allowed"] is True and g_deg["publish_health"] == "DEGRADED"
    assert g_deg["incidents"][0].rule_id == "DQ-COMPLETE-02"

    # 44/50 blocked
    g_low = evaluate_quality_gate(
        scope="hourly",
        completeness_result={"passed": False, "counts": {"missing": 6}, "missing_keys": [{"symbol": f"S{i}", "missing": 1} for i in range(6)]},
        symbol_coverage={"healthy_symbols": 44, "total_symbols": 50, "coverage_pct": 88.0,
                         "degraded_symbols": [f"S{i}" for i in range(6)], "benchmark_ok": True, "consistency_ok": True},
    )
    assert g_low["publish_allowed"] is False and g_low["publish_health"] == "FAILED"

    # BTC missing on daily -> blocked even at 49/50!
    g_btc = evaluate_quality_gate(
        scope="daily",
        completeness_result={"passed": False, "counts": {"missing": 1}, "missing_keys": [{"symbol": "BTC", "missing": 1}]},
        symbol_coverage={"healthy_symbols": 49, "total_symbols": 50, "coverage_pct": 98.0,
                         "degraded_symbols": ["BTC"], "benchmark_ok": False, "consistency_ok": True},
    )
    assert g_btc["publish_allowed"] is False and g_btc["publish_health"] == "FAILED"


def test_r16_calendar_range_window_and_r17_separate_ranking_sql():
    """DuckDB RANGE INTERVAL rejects gapped 7-day MA, and RANKED/PARTIAL rank separately."""
    with duckdb.connect(":memory:") as con:
        # 7 rows spanning 8 calendar days (Dec 4 missing!): RANGE 6 days must yield cnt_7=6 -> NULL ma_7.
        con.execute("CREATE TABLE prices (symbol VARCHAR, bar_date DATE, close DOUBLE)")
        days = [date(2026, 12, d) for d in (1, 2, 3, 5, 6, 7, 8)]
        con.executemany("INSERT INTO prices VALUES ('BTC', ?, 100.0)", [(d,) for d in days])
        cnt_7 = con.execute("""
            SELECT count(close) OVER (
                PARTITION BY symbol ORDER BY bar_date
                RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
            ) AS cnt_7
            FROM prices ORDER BY bar_date DESC LIMIT 1
        """).fetchone()[0]
        assert cnt_7 == 6  # Would have been 7 under buggy ROWS BETWEEN 6 PRECEDING!

        # Verify RANKED and PARTIAL receive independent sector ranks.
        con.execute("""
            CREATE TABLE sc AS SELECT * FROM (VALUES
                ('A', 'DeFi', 'RANKED', 0.80),
                ('B', 'DeFi', 'PARTIAL', 0.95),
                ('C', 'DeFi', 'RANKED', 0.70)
            ) t(symbol, sector, ranking_status, composite_score_weighted)
        """)
        ranks = dict(con.execute("""
            SELECT symbol, dense_rank() OVER (
                PARTITION BY sector, ranking_status ORDER BY composite_score_weighted DESC
            ) FROM sc
        """).fetchall())
        assert ranks == {"A": 1, "C": 2, "B": 1}

    # Confirm actual dbt SQL files contain the R16/R17 fixes.
    tech_sql = (ROOT / "dbt/models/gold/feature_technical_daily.sql").read_text(encoding="utf-8")
    assert "range between interval '6 days' preceding" in tech_sql.lower()
    assert "rows between" not in tech_sql.lower()
    screener_sql = (ROOT / "dbt/models/gold/screener_score.sql").read_text(encoding="utf-8")
    assert "partition by sector, ranking_status" in screener_sql.lower()


def test_r18_readiness_db_failure_and_caddy_metrics_block(monkeypatch):
    """Liveness /api/health stays 200 while /api/ready returns 503 on DB disconnect; Caddy blocks /metrics."""
    monkeypatch.setenv("DASHBOARD_SOURCE", "serving")
    import infra.runtime.db as runtime_db

    def broken_connect(*args, **kwargs):
        raise RuntimeError("PostgreSQL unreachable")

    monkeypatch.setattr(runtime_db, "connect", broken_connect)
    client = TestClient(web_main.app)
    assert client.get("/api/health").status_code == 200
    resp = client.get("/api/ready")
    assert resp.status_code == 503
    assert resp.json()["status"] == "not_ready"

    caddy = (ROOT / "infra/aws/Caddyfile").read_text(encoding="utf-8")
    assert "@metrics path /metrics" in caddy and "403" in caddy


def test_r19_quarantine_retention_prunes_expired_files(tmp_path: Path):
    """Quarantine files older than 90 days are pruned while recent files remain untouched."""
    from src.common.lake_writer import LocalLakeWriter

    writer = LocalLakeWriter(tmp_path)
    for name in ("old-run", "fresh-run"):
        writer.quarantine("binance_ohlcv_1h", name, [{"bad": 1}])
    qdir = tmp_path / "_quarantine" / "binance_ohlcv_1h"
    old_file = qdir / "old-run.jsonl.gz"
    fresh_file = qdir / "fresh-run.jsonl.gz"

    now = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    old_ts = (now - timedelta(days=95)).timestamp()
    fresh_ts = (now - timedelta(days=90)).timestamp()
    os.utime(old_file, (old_ts, old_ts))
    os.utime(fresh_file, (fresh_ts, fresh_ts))

    assert not prune_quarantine(tmp_path, retention_days=100, now_utc=now)
    pruned = prune_quarantine(tmp_path, now_utc=now)
    assert pruned == ["_quarantine/binance_ohlcv_1h/old-run.jsonl.gz"]
    assert not old_file.exists()
    assert fresh_file.exists()


def test_postgres_v005_migrations_known_gaps_and_serving_release_health(tmp_path: Path, monkeypatch):
    """Real PostgreSQL 16 verification for R21-R27:
    - R27: acquire() rejects unmigrated DB unless migrate() ran; 0 DDL after migrate()
    - R21: complete_watermark NEVER jumps over unresolved 09:00Z gap across +1h/+2h/+3h/+4h real runs
    - R22: real build_default_repair_fn fetches missing 09:00Z -> Bronze -> verifies Parquet -> resolves gap
    - R23: WAP _market_gate catches leading-edge missing candle (06:00Z) as 98% DEGRADED, not 100% HEALTHY
    - R24: full gap lifecycle passes under PostgreSQL session TimeZone='Asia/Ho_Chi_Minh' (UTC+7)
    - R25: /api/ready returns 503 with 0 releases and 200 once hourly+daily are published
    - R26: serving.ingestion_health exposes latest 88% coverage & gap ages to crypto_quant_reader
    """
    host = os.environ.get("CRYPTO_QUANT_TEST_PGHOST")
    if not host:
        pytest.skip("Set CRYPTO_QUANT_TEST_PGHOST to run PostgreSQL 16 v0.0.5 integration check")
    port = os.environ.get("CRYPTO_QUANT_TEST_PGPORT", "5432")
    import psycopg

    owner_dsn = f"host={host} port={port} dbname=crypto_quant_dev user=crypto_quant_owner password=ci-owner-only"
    reader_dsn = f"host={host} port={port} dbname=crypto_quant_dev user=crypto_quant_reader password=ci-reader-only"

    # R27: Unmigrated prefix MUST fail acquire(auto_migrate=False) before migrate().
    with psycopg.connect(owner_dsn) as conn:
        unmigrated = StateStore(conn, "v005_unmig_")
        with pytest.raises(RuntimeError, match="State schema not migrated"):
            unmigrated.acquire(tmp_path / "unmig_lake")
        unmigrated.release()

    # R24: Test full gap & task event lifecycle under non-UTC PostgreSQL session timezone (UTC+7).
    lake_tz = tmp_path / "lake_tz"
    lake_tz.mkdir()
    with psycopg.connect(owner_dsn) as conn:
        conn.execute("SET TIME ZONE 'Asia/Ho_Chi_Minh'")
        store = StateStore(conn, "v005_tz_")
        applied = store.migrate()
        assert "004_resilience_gaps_and_dual_watermark.sql" in applied
        store.acquire(lake_tz)
        try:
            t_gap = datetime(2026, 12, 20, 4, 0, tzinfo=UTC)
            t_obs = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
            t_comp = datetime(2026, 12, 20, 3, 0, tzinfo=UTC)
            store.record_gap(
                symbol="ETH", venue="binance", interval="1h", dataset="binance_ohlcv_1h",
                bar_ts=t_gap, reason="missing_candle", detected_at=t_obs, next_retry_at=t_obs,
            )
            gaps_tz = store.list_gaps(symbol="ETH")
            assert len(gaps_tz) == 1
            assert gaps_tz[0]["bar_ts"].utcoffset() == timedelta(0)
            assert store.earliest_open_gap("ETH", "binance_ohlcv_1h").utcoffset() == timedelta(0)

            store.record(
                "r-pg-tz", "ETH", "binance_ohlcv_1h", "degraded", 4, {"gap": 1},
                observed_watermark=t_obs, complete_watermark=t_comp,
            )
            for i in range(1, 4):
                assert store.mark_gap_retrying(
                    symbol="ETH", venue="binance", interval="1h", bar_ts=gaps_tz[0]["bar_ts"],
                    next_retry_at=t_obs + timedelta(hours=i), now=t_obs,
                ) == i
            assert store.list_gaps(symbol="ETH")[0]["status"] == "RETRYING"
            assert store.resolve_gap(
                symbol="ETH", venue="binance", interval="1h", bar_ts=gaps_tz[0]["bar_ts"],
                resolved_at=t_obs + timedelta(hours=4),
            ) is True
        finally:
            store.release()

    # R21 + R22 + R26: Real 50-symbol PG16 multi-hour gap persistence + real self-healing Bronze repair!
    lake_heal = tmp_path / "lake_heal"
    cfg = _load_50_cfg(lake_heal, prefix="v005_heal_")
    t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    gap_dt = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
    gap_ms = int(gap_dt.timestamp()) * 1000

    with psycopg.connect(owner_dsn) as conn:
        # Ensure Serving 001..007 applied TWICE idempotently (creates serving.ingestion_health too).
        for _ in range(2):
            ensure_serving_schema(conn)
        store = StateStore(conn, "v005_heal_")
        store.migrate()

        # Run initial batch (missing ETH 09:00Z) + 4 subsequent hours (09:00Z scrolls past 2h lookback!).
        for step_h in range(0, 5):
            cur_end = t0 + timedelta(hours=step_h)
            with _make_50_asset_client(cfg, missing_by_symbol={"ETH": {gap_ms}}) as client:
                rep = run(cfg, store, job="hourly", end=cur_end, client=client)
            assert rep["health_state"] == "DEGRADED", f"hour +{step_h} falsely flipped to {rep['health_state']}"
            wms = store.get_watermarks("ETH", "binance_ohlcv_1h")
            assert wms["observed_watermark"] == cur_end - timedelta(hours=1)
            assert wms["complete_watermark"] == datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
        assert not verify_bar_in_bronze(lake_heal, "binance_ohlcv_1h", "ETH", gap_dt)

        # R22: Real self-healing repair using build_default_repair_fn (NO lambda _: True!).
        with _make_50_asset_client(cfg) as healed_client:
            repair_fn = build_default_repair_fn(cfg, store, client=healed_client)
            repaired = run_gap_repair(
                store,
                now_utc=datetime.now(UTC) + timedelta(hours=2),
                repair_fn=repair_fn,
            )
        assert repaired["resolved"] == 1
        assert verify_bar_in_bronze(lake_heal, "binance_ohlcv_1h", "ETH", gap_dt)
        assert store.earliest_open_gap("ETH", "binance_ohlcv_1h") is None
        assert store.get_complete_watermark("ETH", "binance_ohlcv_1h") == t0 + timedelta(hours=3)

        # Next normal hourly run is now 100% HEALTHY (50/50)!
        with _make_50_asset_client(cfg) as healed_client:
            rep_after = run(cfg, store, job="hourly", end=t0 + timedelta(hours=5), client=healed_client)
        assert rep_after["health_state"] == "HEALTHY"
        assert rep_after["coverage"]["healthy_tasks"] == 50

        # R26: Verify 88% failed ingestion updates serving.ingestion_health for reader!
        six = [a["symbol"] for a in cfg.universe if a["symbol"] != "BTC"][:6]
        with _make_50_asset_client(cfg, missing_by_symbol={s: {int((t0 + timedelta(hours=5)).timestamp()) * 1000} for s in six}) as bad_client:
            rep_fail = run(cfg, store, job="hourly", end=t0 + timedelta(hours=6), client=bad_client)
        assert rep_fail["health_state"] == "FAILED" and rep_fail["coverage"]["coverage_pct"] == 88.0

    # R23 + R25: Leading-edge gap (missing FIRST bar 06:00Z on ETH) caught by WAP _market_gate as 98% DEGRADED,
    # AND /api/ready returns 503 with 0 releases then 200 after publishing hourly+daily!
    monkeypatch.setenv("DASHBOARD_SOURCE", "serving")
    monkeypatch.setenv("PGHOST", host)
    monkeypatch.setenv("PGPORT", str(port))
    monkeypatch.setenv("PGDATABASE", "crypto_quant_dev")
    monkeypatch.setenv("PGUSER", "crypto_quant_reader")
    monkeypatch.setenv("PGPASSWORD", "ci-reader-only")

    with psycopg.connect(owner_dsn) as conn:
        conn.execute("TRUNCATE state.serving_active_release, state.serving_releases CASCADE")
        conn.commit()
    client_api = TestClient(web_main.app)
    r_empty = client_api.get("/api/ready")
    assert r_empty.status_code == 503 and r_empty.json()["reason"] == "missing_required_releases"

    # Seed isolated 50-symbol DuckDB Gold where ETH is missing the FIRST candle (06:00Z) of 06:00..11:00Z!
    gold_path = tmp_path / "gold_leading_gap.duckdb"
    symbols_50 = [a["symbol"] for a in cfg.universe]
    with duckdb.connect(str(gold_path)) as dcon:
        dcon.execute("CREATE SCHEMA main_gold; CREATE SCHEMA main_ops;")
        dcon.execute("""
            CREATE TABLE main_gold.fact_price_1h (
                symbol VARCHAR, sector VARCHAR, bar_ts TIMESTAMPTZ, close_time TIMESTAMPTZ,
                bar_date DATE, open DECIMAL(38,18), high DECIMAL(38,18), low DECIMAL(38,18),
                close DECIMAL(38,18), volume DECIMAL(38,18), quote_asset_volume DECIMAL(38,18),
                number_of_trades BIGINT, prev_close_1h DECIMAL(38,18), pct_return_1h DOUBLE,
                _ingested_at TIMESTAMPTZ
            );
            CREATE TABLE main_gold.feature_orderflow_1h (
                symbol VARCHAR, sector VARCHAR, bar_ts TIMESTAMPTZ, bar_date DATE,
                session_bucket VARCHAR, is_missing BOOLEAN, quote_asset_volume DECIMAL(38,18),
                number_of_trades BIGINT, pct_return_1h DOUBLE, taker_buy_ratio DOUBLE,
                taker_sell_quote_vol DECIMAL(38,18), net_taker_flow_usd DECIMAL(38,18),
                avg_trade_size_usd DOUBLE, vol_zscore_24h DOUBLE, _ingested_at TIMESTAMPTZ
            );
            CREATE TABLE main_gold.asset_baseline_7d (
                symbol VARCHAR, sector VARCHAR, as_of_bar_ts TIMESTAMPTZ, bars_available_7d INTEGER,
                baseline_status VARCHAR, avg_vol_5m_usd DOUBLE, std_vol_5m_usd DOUBLE,
                avg_taker_buy_7d DOUBLE, std_taker_buy_7d DOUBLE, hourly_ret_std_7d DOUBLE,
                avg_trade_size_7d DOUBLE
            );
        """)
        for sym in symbols_50:
            for h in range(6, 12):
                bar_ts = datetime(2026, 12, 20, h, 0, tzinfo=UTC)
                close_ts = bar_ts + timedelta(hours=1) - timedelta(milliseconds=1)
                ing = datetime(2026, 12, 20, 12, 1, tzinfo=UTC)
                if sym == "ETH" and h == 6:
                    # Leading-edge missing candle on ETH!
                    dcon.execute(
                        "INSERT INTO main_gold.feature_orderflow_1h VALUES (?,?,?,?,'ASIA',true,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)",
                        [sym, "Layer1", bar_ts, date(2026, 12, 20)],
                    )
                    continue
                dcon.execute(
                    "INSERT INTO main_gold.fact_price_1h VALUES (?,?,?,?,?,100,101,99,100,10,1000,25,100,0.0,?)",
                    [sym, "Layer1", bar_ts, close_ts, date(2026, 12, 20), ing],
                )
                dcon.execute(
                    "INSERT INTO main_gold.feature_orderflow_1h VALUES (?,?,?,?,'ASIA',false,1000,25,0.0,0.5,500,0,40.0,0.0,?)",
                    [sym, "Layer1", bar_ts, date(2026, 12, 20), ing],
                )
            dcon.execute(
                "INSERT INTO main_gold.asset_baseline_7d VALUES (?,'Layer1',?,5,'WARMUP',83.3,1.0,0.5,0.05,0.01,40.0)",
                [sym, datetime(2026, 12, 20, 11, 0, tzinfo=UTC)],
            )

    with psycopg.connect(owner_dsn) as conn:
        pub = publish_scope(
            conn, gold_path, "hourly",
            as_of_utc=datetime(2026, 12, 20, 12, 0, tzinfo=UTC),
            include_ops=False,
        )
        assert pub["status"] == "published"

    with psycopg.connect(reader_dsn) as rconn:
        rh = rconn.execute(
            "SELECT publish_health, coverage_summary FROM serving.release_health "
            "WHERE scope='hourly' AND is_current"
        ).fetchone()
        assert rh is not None
        assert rh[0] == "DEGRADED"
        assert rh[1]["coverage_pct"] == 98.0
        assert rh[1]["healthy_symbols"] == 49
        assert rh[1]["degraded_symbols"] == ["ETH"]

        ih = rconn.execute(
            "SELECT latest_health_state, latest_coverage_pct, resolved_gaps_24h "
            "FROM serving.ingestion_health"
        ).fetchone()
        assert ih[0] == "FAILED" and ih[1] == 88.0 and ih[2] >= 1

        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            rconn.execute("SELECT * FROM state.v005_heal_known_gaps").fetchall()
    json.dumps({"verified": True})
