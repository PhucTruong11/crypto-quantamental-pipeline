"""G5-G10 Data Governance tests: Metadata Catalog, Breaking-Change Detection, 5 Quality Pillars, Point-in-Time & G10 Incident Drill."""
from __future__ import annotations

import copy
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
import json
import time

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.lineage import OUTPUT as CATALOG_TS, detect_breaking_changes
from src.common.config import PipelineConfig
from src.ingestion.batch_runner import run
from src.ingestion.replay import execute_replay
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA
from src.ops.quality_governance import (
    as_of_point_in_time,
    check_schema_contract,
    detect_late_revisions,
    evaluate_accuracy,
    evaluate_completeness,
    evaluate_quality_gate,
)
from tests.unit.test_governance_g1_g4 import TrackingMemoryState, _hourly_client


def _load_generated_catalog() -> dict:
    raw = CATALOG_TS.read_text(encoding="utf-8")
    idx = raw.index("{")
    return json.loads(raw[idx:])


def test_g5_g6_catalog_metadata_column_lineage_and_breaking_change_detection():
    cat = _load_generated_catalog()
    views = cat["views"]
    assert "screener_score" in views and "option_chain" in views and "fact_price_1h" in views

    sc = views["screener_score"]
    assert sc["owner"] == "crypto-quant-data"
    assert sc["timezone"] == "UTC"
    assert sc["sla_hours"] == 30
    assert sc["schema_version"] == "v1" and len(sc["schema_hash"]) == 12
    assert len(sc["columns"]) >= 25
    assert all({"name", "unit", "glossary", "source"} <= set(c) for c in sc["columns"])
    assert "insight_sector" in sc["downstream_impact"]

    # G5/G7 Breaking-change detector: additive column is non-breaking; removed column / PK / unit shift is breaking.
    additive = copy.deepcopy(cat)
    additive["views"]["fact_price_1h"]["columns"].append(
        {"name": "vwap_1h", "unit": "USDT", "glossary": "VWAP", "source": "fact_price_1h.vwap_1h"}
    )
    res_add = check_schema_contract(cat, additive)
    assert res_add["passed"] is True
    assert any(c["kind"] == "column_added" for c in res_add["additive_changes"])

    broken = copy.deepcopy(cat)
    broken["views"]["fact_price_1h"]["columns"] = [
        c for c in broken["views"]["fact_price_1h"]["columns"] if c["name"] != "close"
    ]
    broken["views"]["fact_price_1h"]["keys"] = ["symbol"]
    res_brk = check_schema_contract(cat, broken)
    assert res_brk["passed"] is False
    kinds = {c["kind"] for c in res_brk["breaking_changes"]}
    assert {"column_removed", "pk_changed"} <= kinds

    assert any(c["kind"] == "view_removed" for c in detect_breaking_changes(cat, {"views": {}}))


def test_g7_five_quality_pillars_and_completeness_distinctions():
    base = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    slots = [base + timedelta(days=i) for i in range(3)]
    rows = [
        # BTC present on day 0, true zero fees on day 1, missing on day 2
        {"symbol": "BTC", "bar_ts": slots[0], "fees": Decimal("100")},
        {"symbol": "BTC", "bar_ts": slots[1], "fees": Decimal("0")},
        # TAO listed on day 2 (days 0 and 1 are pre_listing, NOT missing!)
        {"symbol": "TAO", "bar_ts": slots[2], "fees": Decimal("50")},
    ]
    comp = evaluate_completeness(
        rows,
        ["BTC", "TAO", "DOGE"],
        slots,
        value_field="fees",
        listing_dates={"TAO": date(2026, 12, 22)},
        not_applicable_symbols={"DOGE"},
    )
    assert comp["passed"] is False
    assert comp["counts"] == {
        "present": 2,
        "zero_value": 1,
        "missing": 1,
        "pre_listing": 2,
        "not_applicable": 3,
    }
    assert comp["missing_keys"] == [{"symbol": "BTC", "slot": slots[2].isoformat()}]

    # Accuracy: valid rows with OKX spread > 1% -> non-blocking warning; invalid OHLC -> blocking error.
    acc_warn = evaluate_accuracy(
        [{
            "symbol": "METIS", "bar_ts": slots[0], "close_time": slots[0] + timedelta(hours=23),
            "open": Decimal("10"), "high": Decimal("12"), "low": Decimal("9"), "close": Decimal("10"),
            "quote_asset_volume": Decimal("500"), "number_of_trades": 10, "okx_close": Decimal("10.5"),
        }],
        now_utc=slots[1],
    )
    assert acc_warn["passed"] is True
    assert len(acc_warn["spread_warnings"]) == 1

    acc_bad = evaluate_accuracy(
        [{
            "symbol": "BTC", "bar_ts": slots[0], "close_time": slots[0] + timedelta(hours=23),
            "open": Decimal("100"), "high": Decimal("90"), "low": Decimal("95"), "close": Decimal("100"),
            "quote_asset_volume": Decimal("-1"), "number_of_trades": 10,
        }],
        now_utc=slots[1],
    )
    assert acc_bad["passed"] is False and len(acc_bad["ohlc_errors"]) == 1


def test_g8_point_in_time_prevents_future_revision_leakage():
    t0 = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    t_query = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
    t_late = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)

    versions = [
        {"symbol": "BTC", "bar_ts": t0, "close": Decimal("100"), "_ingested_at": t0 + timedelta(minutes=5)},
        {"symbol": "BTC", "bar_ts": t0, "close": Decimal("105"), "_ingested_at": t_late},
        {"symbol": "BTC", "bar_ts": t_late, "close": Decimal("110"), "_ingested_at": t_late + timedelta(minutes=1)},
    ]

    # Querying point-in-time at 09:00Z MUST see close=100 (NOT late 105 revision and NOT 11:00Z bar!).
    at_9am = as_of_point_in_time(versions, as_of_utc=t_query)
    assert len(at_9am) == 1 and at_9am[0]["close"] == Decimal("100")

    # Querying at 12:00Z sees the revised 105 on 08:00Z and 110 on 11:00Z.
    at_noon = as_of_point_in_time(versions, as_of_utc=t_late + timedelta(hours=1))
    assert [(r["bar_ts"], r["close"]) for r in at_noon] == [(t0, Decimal("105")), (t_late, Decimal("110"))]

    revs = detect_late_revisions(versions)
    assert len(revs) == 1 and revs[0]["original_value"] == "100" and revs[0]["revised_value"] == "105"


def test_g10_end_to_end_incident_drill_from_fault_to_verified_recovery(tmp_path):
    """Simulate full 9-step G10 drill: fault -> detect -> alert -> scope -> replay -> validate -> publish -> cache -> verify."""
    cfg = PipelineConfig.load("BTC,ETH", str(tmp_path), "g10_")
    cfg = replace(cfg, values={**cfg.values, "windows": {**cfg.values["windows"], "hourly_init_hours": 6, "hourly_lookback_hours": 2}})
    state = TrackingMemoryState()
    base = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=6)
    slots = [base + timedelta(hours=i) for i in range(6)]

    # Step 1: Initial capture + late revision (100 -> 108 at 03:00Z), then corrupt Bronze by dropping BTC 02:00Z.
    assert run(cfg, state, "hourly", end=end, client=_hourly_client({}))["status"] == "completed"
    time.sleep(0.02)
    h3_ms = int((base + timedelta(hours=3)).timestamp() * 1000)
    assert run(cfg, state, "hourly", end=end, client=_hourly_client({h3_ms: "108"}))["status"] == "completed"

    part = cfg.lake_root / "bronze" / "binance_ohlcv_1h" / "dt=2026-12-20" / "part-0.parquet"
    before_eth = {
        r["bar_ts"].astimezone(UTC): r["close"]
        for r in pq.ParquetFile(part).read().to_pylist()
        if r["symbol"] == "ETH"
    }
    broken_rows = [
        r for r in pq.ParquetFile(part).read().to_pylist()
        if not (r["symbol"] == "BTC" and r["bar_ts"].astimezone(UTC) == base + timedelta(hours=2))
    ]
    pq.write_table(pa.Table.from_pylist(broken_rows, schema=CANDLE_ARROW_SCHEMA), part, compression="zstd")

    # Step 2 & 3: Detect missing slot & open blocking QualityIncident (blocks Serving publish!).
    comp_before = evaluate_completeness(broken_rows, ["BTC", "ETH"], slots)
    acc_before = evaluate_accuracy(broken_rows, now_utc=end)
    gate_before = evaluate_quality_gate(scope="hourly", completeness_result=comp_before, accuracy_result=acc_before)
    assert gate_before["publish_allowed"] is False and gate_before["blocking_count"] == 1
    incident = gate_before["incidents"][0]
    assert incident.rule_id == "DQ-COMPLETE-01" and incident.status == "open"

    # Step 4: Identify impact from generated catalog (fact_price_1h -> downstream views).
    cat = _load_generated_catalog()
    impacted_views = cat["views"]["fact_price_1h"]["downstream_impact"]
    assert "feature_orderflow_1h" in impacted_views

    # Step 5, 6, 7, 8: Selective Replay for ONLY BTC -> re-validate Quality Gate -> Atomic Publish -> Cache Refresh.
    cache = {"etag": "v1-old", "release_id": "hourly-old"}

    def atomic_publish_and_refresh_cache(plan):
        replayed_rows = pq.ParquetFile(part).read().to_pylist()
        comp_after = evaluate_completeness(replayed_rows, ["BTC", "ETH"], slots)
        acc_after = evaluate_accuracy(replayed_rows, now_utc=end)
        gate_after = evaluate_quality_gate(scope="hourly", completeness_result=comp_after, accuracy_result=acc_after)
        assert gate_after["publish_allowed"] is True, gate_after
        new_rel = f"hourly-recovered-{plan['window_start_utc'][:13]}"
        cache["release_id"] = new_rel
        cache["etag"] = "v2-recovered"
        return new_rel

    replay_res = execute_replay(
        cfg, state, "binance_ohlcv_1h", ["BTC"],
        base + timedelta(hours=2), base + timedelta(hours=4),
        layer="all", publish_fn=atomic_publish_and_refresh_cache,
    )
    assert replay_res["status"] == "completed"
    assert cache["release_id"] == replay_res["release_id"] and cache["etag"] == "v2-recovered"

    # Step 9: Verify recovery by key comparison (BTC repaired, out-of-scope ETH 100% unchanged) & resolve incident!
    final_rows = pq.ParquetFile(part).read().to_pylist()
    after_eth = {r["bar_ts"].astimezone(UTC): r["close"] for r in final_rows if r["symbol"] == "ETH"}
    after_btc = {r["bar_ts"].astimezone(UTC): r["close"] for r in final_rows if r["symbol"] == "BTC"}
    assert after_eth == before_eth
    assert len(after_btc) == 6 and after_btc[base + timedelta(hours=2)] == Decimal("100")
    assert after_btc[base + timedelta(hours=3)] == Decimal("108")
    incident.resolve()
    assert incident.status == "resolved" and incident.resolved_at_utc is not None
