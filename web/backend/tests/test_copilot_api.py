"""HTTP & SSE boundary tests for /api/copilot/* endpoints, kill-switch, rate-limit, and Serving reader isolation."""
from __future__ import annotations

import json
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from infra.runtime import db
from web.backend import main
from web.backend.harness.snapshot_reader import read_serving_harness_snapshot
from web.backend.tests.preview import full_preview_data


@pytest.fixture
def preview_client(monkeypatch, tmp_path):
    folder = tmp_path / "fixture"
    folder.mkdir()
    for key, rows in full_preview_data().items():
        pq.write_table(pa.Table.from_pylist(rows), folder / f"{key}.parquet")
    (tmp_path / "current").write_text("fixture", encoding="utf-8")

    monkeypatch.setenv("DASHBOARD_SOURCE", "preview")
    monkeypatch.setenv("DASHBOARD_PREVIEW_DIR", str(tmp_path))
    monkeypatch.delenv("QUANT_COPILOT_API_KEY", raising=False)
    monkeypatch.delenv("QUANT_COPILOT_ENABLED", raising=False)
    monkeypatch.setattr(db, "connect", MagicMock(side_effect=RuntimeError("should not connect in preview")))
    monkeypatch.setattr(main, "_cache", None)
    monkeypatch.setattr(main, "_harness_cache", None)
    main._copilot_limiter.reset()
    main._copilot_inflight.clear()
    main._copilot_engine.cache.clear()
    with TestClient(main.app) as client:
        yield client


def test_copilot_meta_exposes_providers_and_presets_without_secrets(preview_client, monkeypatch):
    demo_env_key = "AIza" + "SecretNeverExposed1234567890"
    monkeypatch.setenv("QUANT_COPILOT_API_KEY", demo_env_key)
    resp = preview_client.get("/api/copilot/meta")
    assert resp.status_code == 200
    body = resp.json()
    assert body["enabled"] is True
    assert body["ml_tool_enabled"] is False
    assert body["server_key_configured"] is True
    assert demo_env_key not in resp.text
    assert {p["id"] for p in body["providers"]} == {"gemini", "groq", "xai", "openrouter", "openai"}
    assert len(body["presets"]) == 8
    assert len(body["tools"]) == 8


def test_copilot_ask_no_key_preset_and_natural_question(preview_client):
    r1 = preview_client.post("/api/copilot/ask", json={"preset_id": "explain_screener", "symbol": "BTC"})
    assert r1.status_code == 200
    d1 = r1.json()
    assert d1["mode"] == "deterministic"
    assert d1["versions"]["source"] == "preview"
    assert d1["tool_calls"][0]["tool_name"] == "explain_screener_score"
    assert d1["evidence"][0]["metrics"]["symbol"] == "BTC"

    r2 = preview_client.post("/api/copilot/ask", json={"question": "So sánh dòng tiền BTC và ETH 24h"})
    assert r2.status_code == 200
    d2 = r2.json()
    assert d2["mode"] == "deterministic"
    assert d2["tool_calls"][0]["tool_name"] == "get_market_orderflow"
    assert d2["evidence"][0]["metrics"]["comparison"]["symbol"] == "ETH"


def test_copilot_stream_emits_sse_steps_and_final_result(preview_client):
    resp = preview_client.post("/api/copilot/stream", json={"preset_id": "defi_options", "symbol": "BTC"})
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    events = [
        json.loads(line[6:])
        for line in resp.text.splitlines()
        if line.startswith("data: ")
    ]
    types = [e["type"] for e in events]
    assert "status" in types
    assert "tool_result" in types
    assert "result" in types
    assert types[-1] == "done"
    final = next(e["data"] for e in events if e["type"] == "result")
    assert final["evidence"][0]["metrics"]["deribit_options"]["currency"] == "BTC"


def test_copilot_kill_switch_preserves_dashboard(preview_client, monkeypatch):
    monkeypatch.setenv("QUANT_COPILOT_ENABLED", "0")
    assert preview_client.post("/api/copilot/ask", json={"preset_id": "data_quality"}).status_code == 503
    assert preview_client.get("/api/dashboard?view=overview").status_code == 200


def test_copilot_rate_limit_and_bounded_metrics(preview_client, monkeypatch):
    monkeypatch.setattr(main._copilot_limiter, "max_requests", 2)
    main._copilot_limiter.reset()
    secret = "AIza" + "SecretLeakCheck12345678901234"
    assert preview_client.post(
        "/api/copilot/ask",
        json={"question": "DROP TABLE serving.screener_score"},
        headers={"X-LLM-Api-Key": secret},
    ).status_code == 400
    assert preview_client.post("/api/copilot/ask", json={"preset_id": "data_quality"}).status_code == 200
    limited = preview_client.post("/api/copilot/ask", json={"preset_id": "data_quality"})
    assert limited.status_code == 429
    assert int(limited.headers["retry-after"]) >= 1

    metrics_text = preview_client.get("/metrics").text
    assert 'quant_copilot_requests_total{mode="rejected",status="429"}' in metrics_text
    assert 'quant_copilot_tool_calls_total{tool="get_data_quality",status=' in metrics_text
    assert secret not in metrics_text
    assert "DROP TABLE" not in metrics_text


def test_serving_harness_reader_uses_repeatable_read_readonly_transaction():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    executed: list[str] = []
    tables = ["screener_score", "serving_releases", "release_health", "pipeline_health"]
    releases = [
        {
            "scope": "daily",
            "release_id": "daily-1",
            "published_seq": 1,
            "checksum_sha256": "abc",
            "as_of_utc": "2026-12-29T00:00:00+00:00",
            "published_at": "2026-12-29T00:15:00+00:00",
            "source_hourly_release_id": None,
            "row_counts": {"screener_score": 1},
        }
    ]
    health = [{"scope": "daily", "publish_health": "HEALTHY", "coverage_summary": {"coverage_pct": 100.0}}]

    def execute(sql):
        executed.append(sql)
        if "information_schema" in sql:
            cursor.__iter__.return_value = [{"table_name": name} for name in tables]
            return []
        if "FROM serving.serving_releases" in sql:
            return releases
        if "FROM serving.release_health" in sql:
            return health
        if "rank_momentum" in sql:
            return [{"symbol": "BTC", "sector": "Layer1", "day": "2026-12-29", "rank_momentum": 0.9, "factors": 6}]
        if "min(bar_date)" in sql:
            return [{"first_day": "2026-12-29", "last_day": "2026-12-29", "candles": 1, "compared": 0, "anomalies": 0}]
        if "from serving.screener_score" in sql:
            return [{"symbol": "BTC", "sector": "Layer1", "day": "2026-12-29", "snapshot": None, "status": "PARTIAL", "factors": 4}]
        if "from serving.fact_price_daily" in sql and "order by symbol" in sql:
            return [{"symbol": "BTC", "day": "2026-12-29", "open": 100, "high": 101, "low": 99, "close": 100, "volume": 1000}]
        return []

    cursor.execute.side_effect = execute
    rev, snap = read_serving_harness_snapshot(connection)
    assert rev is not None and snap is not None
    assert "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY" in executed
    assert "SET LOCAL TIME ZONE 'UTC'" in executed
    assert "SET LOCAL statement_timeout = '5s'" in executed
    assert snap.screener_details["BTC"]["rank_momentum"] == 0.9
    assert snap.lineage["daily"]["publish_health"] == "HEALTHY"
    # Revalidation with identical revision skips table reads
    executed.clear()
    rev2, snap2 = read_serving_harness_snapshot(connection, previous_revision=rev)
    assert rev2 == rev and snap2 is None


def test_copilot_sector_ranking_preset_and_related_links(preview_client):
    resp = preview_client.post("/api/copilot/ask", json={"preset_id": "sector_ranking"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["tool_calls"][0]["tool_name"] == "get_sector_and_ranking"
    assert body["evidence"][0]["metrics"]["cohorts_separated"] is True
    assert any(link["hash"] == "sectors" for link in body["related_links"])
    assert len(body["follow_ups"]) >= 1
    assert len(body["chart_specs"]) == 1 and body["chart_specs"][0]["kind"] == "bar"


def test_copilot_inflight_duplicate_returns_409(preview_client):
    fp = main._copilot_inflight.fingerprint("testclient", "Test dup", None, "BTC")
    assert main._copilot_inflight.acquire(fp) is True
    try:
        dup = preview_client.post("/api/copilot/ask", json={"question": "Test dup", "symbol": "BTC"})
        assert dup.status_code == 409
    finally:
        main._copilot_inflight.release(fp)


def test_copilot_test_key_endpoint_ok_missing_and_ssrf_rejected(preview_client, monkeypatch):
    missing = preview_client.post("/api/copilot/test-key")
    assert missing.status_code == 400 and missing.json()["code"] == "missing_api_key"

    demo_key = "gsk" + "_endpointcheck1234567890"
    ssrf = preview_client.post(
        "/api/copilot/test-key",
        headers={"X-LLM-Api-Key": demo_key, "X-LLM-Provider": "http://127.0.0.1:9999"},
    )
    assert ssrf.status_code == 400 and ssrf.json()["code"] == "unsupported_provider"
    assert demo_key not in ssrf.text

    def ok_transport(url, headers, body, timeout_s):
        return 200, json.dumps({"choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}]}).encode("utf-8")

    monkeypatch.setattr(main._copilot_engine, "transport", ok_transport)
    ok_resp = preview_client.post(
        "/api/copilot/test-key",
        headers={"X-LLM-Api-Key": demo_key, "X-LLM-Provider": "groq", "X-LLM-Model": "llama-3.3-70b-versatile"},
    )
    assert ok_resp.status_code == 200
    assert ok_resp.json()["ok"] is True
    assert demo_key not in ok_resp.text


def test_copilot_models_endpoint_and_parallel_slots_and_concurrency_cap(preview_client, monkeypatch):
    missing = preview_client.post("/api/copilot/models")
    assert missing.status_code == 400 and missing.json()["code"] == "missing_api_key"

    demo_key = "AIza" + "ModelListSecretKey1234567890"
    monkeypatch.setattr(
        main,
        "list_provider_models",
        lambda *, provider, api_key: {
            "ok": True,
            "provider": provider,
            "models": ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite"],
            "count": 2,
            "latency_ms": 42.0,
        },
    )
    listed = preview_client.post(
        "/api/copilot/models",
        headers={"X-LLM-Api-Key": demo_key, "X-LLM-Provider": "gemini"},
    )
    assert listed.status_code == 200
    assert listed.json()["models"] == ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite"]
    assert demo_key not in listed.text

    # Parallel compare slots with identical question must NOT collide with 409, while same slot still dedups.
    fp_slot1 = main._copilot_inflight.fingerprint("testclient", "So sánh BTC", None, "BTC", slot="slot-1:det:")
    assert main._copilot_inflight.acquire(fp_slot1) is True
    try:
        same_slot = preview_client.post(
            "/api/copilot/ask",
            json={"question": "So sánh BTC", "symbol": "BTC"},
            headers={"X-Copilot-Slot": "slot-1"},
        )
        assert same_slot.status_code == 409
        other_slot = preview_client.post(
            "/api/copilot/ask",
            json={"question": "So sánh BTC", "symbol": "BTC"},
            headers={"X-Copilot-Slot": "slot-2"},
        )
        assert other_slot.status_code == 200
    finally:
        main._copilot_inflight.release(fp_slot1)

    # Anti-spoof proxy check: rightmost hop from trusted proxy wins over spoofed leftmost XFF value.
    fake_req = MagicMock()
    fake_req.client.host = "127.0.0.1"
    fake_req.headers = {"x-forwarded-for": "1.2.3.4, 203.0.113.9"}
    assert main._client_key(fake_req) == "203.0.113.9"
    fake_req.client.host = "198.51.100.7"  # untrusted direct public peer
    assert main._client_key(fake_req) == "198.51.100.7"

    # Global concurrency semaphore returns 503 for Copilot without touching /api/dashboard.
    from threading import BoundedSemaphore

    busy_sem = BoundedSemaphore(1)
    assert busy_sem.acquire(blocking=False) is True
    monkeypatch.setattr(main, "_copilot_semaphore", busy_sem)
    try:
        busy = preview_client.post("/api/copilot/ask", json={"preset_id": "data_quality"})
        assert busy.status_code == 503
        assert busy.headers["retry-after"] == "3"
        assert preview_client.get("/api/dashboard?view=overview").status_code == 200
    finally:
        busy_sem.release()

    # Verify new presets (risk_correlation & asset_filter) + active_view context routing via HTTP API.
    r_risk = preview_client.post("/api/copilot/ask", json={"preset_id": "risk_correlation", "symbol": "ETH"})
    assert r_risk.status_code == 200
    assert r_risk.json()["tool_calls"][0]["tool_name"] == "get_risk_and_correlation"
    assert len(r_risk.json()["chart_specs"]) == 1

    r_flt = preview_client.post("/api/copilot/ask", json={"preset_id": "asset_filter"})
    assert r_flt.status_code == 200
    assert r_flt.json()["tool_calls"][0]["tool_name"] == "screen_assets_by_filter"
    assert r_flt.json()["evidence"][0]["metrics"]["matched_count"] >= 1

    r_ctx = preview_client.post(
        "/api/copilot/ask",
        json={"question": "Tóm tắt nhanh giúp tôi", "symbol": "BTC", "active_view": "options"},
    )
    assert r_ctx.status_code == 200
    assert r_ctx.json()["tool_calls"][0]["tool_name"] == "get_defi_and_options"
