"""Unit tests for the local Read-Only MCP Server (scripts/mcp_server.py) and multi-model eval CLI."""
from __future__ import annotations

from datetime import UTC, datetime
import io
import json

from scripts.eval_copilot import (
    BENCHMARK_PRESETS,
    format_markdown_report,
    list_provider_models,
    main as eval_main,
    select_cases,
)
from scripts.mcp_server import MCP_PROTOCOL_VERSION, QuantVisionMCPServer
from tests.unit.test_ai_harness import _golden_snapshot
from web.backend.harness.providers import _parse_gemini_response


def _make_server():
    snap = _golden_snapshot(hourly_health="DEGRADED", degraded_symbols=["ETH"])
    return QuantVisionMCPServer(
        lambda prev: (("rev1",), None) if prev == ("rev1",) else (("rev1",), snap),
        now_fn=lambda: datetime(2026, 12, 29, 9, 44, tzinfo=UTC),
    )


def test_mcp_stdio_initialize_list_call_and_reject_unknown_tool():
    server = _make_server()
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "explain_screener_score", "arguments": {"symbol": "BTC"}},
        },
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "get_data_quality", "arguments": {"symbol": "ETH"}},
        },
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "drop_table_evil", "arguments": {}},
        },
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {"name": "explain_screener_score", "arguments": {"symbol": "FAKECOIN99"}},
        },
        {"jsonrpc": "2.0", "id": 8, "method": "initialize", "params": {"protocolVersion": "2099-01-01"}},
    ]
    stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\nnot-valid-json\n")
    stdout = io.StringIO()
    assert server.serve_stdio(stdin=stdin, stdout=stdout) == 0

    responses = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
    # 8 requests with ids + 1 parse error (notification produces no response)
    assert len(responses) == 9

    by_id = {r["id"]: r for r in responses if r["id"] is not None}
    assert by_id[1]["result"]["protocolVersion"] == "2024-11-05"
    assert by_id[8]["result"]["protocolVersion"] == MCP_PROTOCOL_VERSION
    assert by_id[2]["result"] == {}

    tools = by_id[3]["result"]["tools"]
    assert len(tools) == 8
    assert {t["name"] for t in tools} == {
        "explain_screener_score",
        "get_market_orderflow",
        "get_defi_and_options",
        "get_data_quality",
        "get_sector_and_ranking",
        "get_metric_definition",
        "get_risk_and_correlation",
        "screen_assets_by_filter",
    }

    btc_res = by_id[4]["result"]
    assert btc_res["isError"] is False
    assert btc_res["structuredContent"]["metrics"]["factors_available"] == 4
    assert btc_res["structuredContent"]["provenance"]["lineage"]["daily"]["release_id"] == "daily-20261229T000000Z-aaaa1111"

    eth_qual = by_id[5]["result"]["structuredContent"]
    assert "DEGRADED_SYMBOL:ETH" in eth_qual["warnings"]
    assert "STALE_SCOPE:hourly" in eth_qual["warnings"]

    # Unauthorized tool returns JSON-RPC invalid params (-32602)
    assert by_id[6]["error"]["code"] == -32602
    # Unknown symbol returns MCP isError=True cleanly without fabrication
    assert by_id[7]["result"]["isError"] is True
    assert "UNKNOWN_SYMBOL" in by_id[7]["result"]["structuredContent"]["warnings"]
    # Invalid JSON line produces -32700 parse error
    assert any(r.get("error", {}).get("code") == -32700 for r in responses)


def test_gemini_response_skips_internal_thought_parts():
    parsed = _parse_gemini_response({
        "candidates": [{
            "content": {
                "parts": [
                    {"text": "Internal draft 999999", "thought": True},
                    {"text": "BTC đạt 74.5 điểm (PARTIAL)."},
                ],
            },
            "finishReason": "STOP",
        }],
        "usageMetadata": {"promptTokenCount": 100, "candidatesTokenCount": 25},
    })
    assert parsed.text == "BTC đạt 74.5 điểm (PARTIAL)."
    assert "999999" not in parsed.text


def test_eval_copilot_quick_suite_presets_discovery_and_missing_key_guard(monkeypatch):
    quick = select_cases(suite="quick")
    assert len(quick) == 12
    assert sum(1 for c in quick if c.expect_rejected) == 2
    hard = select_cases(suite="hard")
    assert len(hard) == 10
    assert sum(1 for c in hard if c.expect_rejected) == 3
    assert len(select_cases(suite="full")) == 25
    assert len(BENCHMARK_PRESETS["ai-studio"]) == 4
    assert len(BENCHMARK_PRESETS["groq"]) == 2

    md = format_markdown_report([{
        "label": "demo",
        "llm_live_pct": None,
        "tool_accuracy_pct": 100.0,
        "grounding_clean_pct": 100.0,
        "rule_accuracy_pct": 100.0,
        "security_block_pct": None,
        "p50_ms": 1.0,
        "p95_ms": 2.0,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
        "est_usd_per_100": 0.0,
        "fallbacks": {"rate_limited": 2},
    }])
    assert "| N/A | 100.0% | 100.0% | 100.0% | N/A |" in md
    assert "rate_limited×2" in md

    gemini_models = list_provider_models(
        "gemini",
        "AIza" + "fake_key_01234567890123456789",
        getter=lambda url, hdrs, t: {
            "models": [
                {"name": "models/gemini-2.5-flash-lite", "supportedGenerationMethods": ["generateContent"]},
                {"name": "models/text-embedding-004", "supportedGenerationMethods": ["embedContent"]},
                {"name": "models/gemma-4-31b-it", "supportedGenerationMethods": ["generateContent"]},
            ]
        },
    )
    assert gemini_models == ["gemini:gemini-2.5-flash-lite", "gemini:gemma-4-31b-it"]

    groq_models = list_provider_models(
        "groq",
        "gsk" + "_fake_key_01234567890123456789",
        getter=lambda url, hdrs, t: {
            "data": [
                {"id": "openai/gpt-oss-20b"},
                {"id": "whisper-large-v3"},
                {"id": "moonshotai/kimi-k2-instruct-0905"},
            ]
        },
    )
    assert groq_models == ["groq:moonshotai/kimi-k2-instruct-0905", "groq:openai/gpt-oss-20b"]

    for env_name in ("GEMINI_API_KEY", "GOOGLE_API_KEY", "GROQ_API_KEY"):
        monkeypatch.delenv(env_name, raising=False)
    assert eval_main(["--preset", "all", "--suite", "quick"]) == 2
