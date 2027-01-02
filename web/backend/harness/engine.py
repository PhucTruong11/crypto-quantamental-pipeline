"""Single-agent AI Harness orchestrator with No-Key fast-path, BYOK tool-calling, and safe fallback."""
from __future__ import annotations

from datetime import UTC, datetime
import json
import re
from time import perf_counter
from typing import Any, Iterator

from web.backend.harness.contracts import (
    ALLOWED_TOOLS,
    CopilotRequest,
    CopilotResponse,
    RequestContext,
    ToolCallRecord,
    ToolOutput,
    VersionContext,
)
from web.backend.harness.providers import LLMProviderError, TransportFn, call_llm
from web.backend.harness.safety import (
    ProviderPolicyError,
    redact_secrets,
    sanitize_symbol,
    screen_question,
    validate_provider_and_model,
    verify_numeric_grounding,
)
from web.backend.harness.snapshot_reader import HarnessSnapshot, ReleaseKeyedToolCache
from web.backend.harness.tools import TOOL_DECLARATIONS, execute_tool

_HOURS_RE = re.compile(r"\b(\d{1,3})\s*(?:h|hr|hrs|hour|hours|giờ|g)\b", re.IGNORECASE)
_DAYS_RE = re.compile(r"\b(\d{1,2})\s*(?:d|day|days|ngày|n)\b", re.IGNORECASE)
_UPPER_TOKEN_RE = re.compile(r"\b[A-Z]{2,10}\b")
_STOPWORDS = frozenset({
    "AI", "API", "ATM", "BYOK", "CSV", "DB", "DEFI", "ETH", "BTC", "FAQ", "HTTP", "HTTPS",
    "IV", "JSON", "LLM", "ML", "NULL", "OI", "OKX", "OPS", "PARTIAL", "RANKED", "SLA",
    "SQL", "STALE", "TVL", "UI", "USD", "USDT", "UTC", "VN", "WAP", "WHY", "HOW", "WHAT",
})

TOOL_SELECTOR_SYSTEM_PROMPT = (
    "You are QuantVision Copilot (read-only). Never invent numbers. "
    "Pick 1-4 tools matching ALL parts of the question (use compare_symbol on explain_screener_score / get_market_orderflow / "
    "get_risk_and_correlation when comparing two tickers; use screen_assets_by_filter for multi-condition asset filtering)."
)

SYNTHESIS_SYSTEM_PROMPT_VI = (
    "QuantVision Copilot: CHỈ dùng số liệu và cảnh báo có thật trong TOOL_EVIDENCE, không bịa số hay dự báo giá. "
    "Giữ phân biệt NULL/0, RANKED/PARTIAL, snapshot DeFi/lịch sử 90N. "
    "CHỈ nêu cảnh báo DEGRADED hoặc STALE khi mảng warnings chứa đúng cờ DEGRADED/STALE (không gắn DEGRADED/STALE cho PREVIEW_SOURCE). "
    "Trả lời ngắn gọn bằng tiếng Việt (Markdown rõ ràng)."
)

SYNTHESIS_SYSTEM_PROMPT_EN = (
    "QuantVision Copilot: use ONLY figures/warnings present in TOOL_EVIDENCE; never invent numbers or forecasts. "
    "Preserve NULL vs 0, RANKED vs PARTIAL, live DeFi vs 90D history. "
    "ONLY state DEGRADED or STALE if warnings explicitly include DEGRADED/STALE (never call PREVIEW_SOURCE DEGRADED/STALE). Be concise."
)


def _extract_symbols(question: str, snapshot: HarnessSnapshot, fallback_symbol: str | None) -> list[str]:
    universe = snapshot.symbols
    found: list[str] = []
    for raw in re.findall(r"\b[A-Za-z0-9]{2,10}\b", question or ""):
        cand = raw.upper()
        if cand in universe and cand not in found:
            found.append(cand)
    if not found and fallback_symbol:
        clean = sanitize_symbol(fallback_symbol)
        if clean:
            found.append(clean)
    return found


def _detect_explicit_unknown_symbol(question: str, snapshot: HarnessSnapshot) -> str | None:
    """Catch explicit requests for an unrecognized uppercase ticker such as 'mã FAKECOIN'."""
    explicit = re.search(r"(?:mã|symbol|ticker|token|coin)\s+([A-Za-z0-9]{2,12})\b", question or "", re.IGNORECASE)
    if explicit:
        cand = sanitize_symbol(explicit.group(1))
        if cand and cand not in snapshot.symbols and cand not in _STOPWORDS:
            return cand
    return None


def _extract_hours(question: str, requested_hours: int | None) -> int:
    if requested_hours is not None:
        return max(1, min(168, int(requested_hours)))
    m_h = _HOURS_RE.search(question or "")
    if m_h:
        return max(1, min(168, int(m_h.group(1))))
    m_d = _DAYS_RE.search(question or "")
    if m_d:
        return max(1, min(168, int(m_d.group(1)) * 24))
    return 24


_ACTIVE_VIEWS = frozenset({
    "overview", "terminal", "asset", "screener", "sectors", "defi", "compare", "flow",
    "momentum", "risk", "correlation", "portfolio", "options", "radar", "health", "operations", "pipeline",
})


def _extract_days_window(question: str) -> int:
    m = _DAYS_RE.search(question or "")
    if m:
        val = int(m.group(1))
        if val >= 30:
            return min(365, val)
    m3 = re.search(r"\b(30|60|90|180|365)\s*(?:d|day|days|ngày|n)\b", question or "", re.IGNORECASE)
    if m3:
        return int(m3.group(1))
    return 90


def _parse_filter_args(q_low: str, snapshot: HarnessSnapshot) -> dict[str, Any]:
    args: dict[str, Any] = {"ranking_status": "ALL", "limit": 8}
    if "ranked" in q_low and "partial" not in q_low:
        args["ranking_status"] = "RANKED"
    elif "partial" in q_low and "ranked" not in q_low:
        args["ranking_status"] = "PARTIAL"
    for s_row in snapshot.payload.get("sectors", []):
        s_name = str(s_row.get("sector") or "")
        if s_name and s_name.lower() in q_low:
            args["sector"] = s_name
            break
    if any(k in q_low for k in ("lợi suất 30 ngày dương", "ret_30d > 0", "ret 30d dương", "30 ngày dương", "30n dương")):
        args["min_ret_30d_pct"] = 0.0
    if any(k in q_low for k in ("có defi", "has_defi", "có tvl", "có phí defi")):
        args["has_defi_only"] = True
    m_buy = re.search(r"(?:tỷ lệ mua|mua chủ động|buy share|taker buy)\s*(?:>|>=|trên|lớn hơn)\s*(\d+(?:[.,]\d+)?)", q_low)
    if m_buy:
        args["min_buy_share_pct"] = float(m_buy.group(1).replace(",", "."))
    m_ret = re.search(r"(?:lợi suất 30|ret_30d|30 ngày|30n)\s*(?:>|>=|trên|lớn hơn)\s*(-?\d+(?:[.,]\d+)?)", q_low)
    if m_ret:
        args["min_ret_30d_pct"] = float(m_ret.group(1).replace(",", "."))
    m_vol = re.search(r"(?:biến động|vol(?:atility)?)\s*(?:<|<=|dưới|nhỏ hơn)\s*(\d+(?:[.,]\d+)?)", q_low)
    if m_vol:
        args["max_vol_30d_pct"] = float(m_vol.group(1).replace(",", "."))
    if any(k in q_low for k in ("biến động thấp nhất", "rủi ro thấp nhất", "lowest vol", "vol thấp nhất")):
        args["sort_by"] = "vol_30d_ann"
        args["sort_order"] = "asc"
    elif any(k in q_low for k in ("lợi suất 30", "tăng mạnh nhất 30", "ret_30d")):
        args["sort_by"] = "ret_30d"
        args["sort_order"] = "desc"
    elif any(k in q_low for k in ("tvl cao nhất", "theo tvl")):
        args["sort_by"] = "tvl_usd"
        args["sort_order"] = "desc"
    elif any(k in q_low for k in ("phí cao nhất", "fees")):
        args["sort_by"] = "fees_30d_usd"
        args["sort_order"] = "desc"
    return args


def plan_deterministic_tools(
    req: CopilotRequest,
    clean_question: str,
    snapshot: HarnessSnapshot,
    *,
    include_default_fallback: bool = True,
) -> list[tuple[str, dict[str, Any]]]:
    """Deterministic zero-LLM planner for presets, No-Key instant queries, and safe fallback."""
    default_sym = sanitize_symbol(req.symbol) or ("BTC" if "BTC" in snapshot.symbols else next(iter(sorted(snapshot.symbols)), "BTC"))
    if req.preset_id:
        pid = req.preset_id.strip().lower()
        if pid == "explain_screener":
            args_sc: dict[str, Any] = {"symbol": default_sym}
            if req.compare_symbol:
                args_sc["compare_symbol"] = sanitize_symbol(req.compare_symbol) or req.compare_symbol
            return [("explain_screener_score", args_sc)]
        if pid == "market_orderflow":
            args: dict[str, Any] = {"symbol": default_sym, "hours": _extract_hours(clean_question, req.hours)}
            if req.compare_symbol:
                args["compare_symbol"] = sanitize_symbol(req.compare_symbol) or req.compare_symbol
            return [("get_market_orderflow", args)]
        if pid == "defi_options":
            return [("get_defi_and_options", {"symbol": default_sym})]
        if pid == "data_quality":
            return [("get_data_quality", {"symbol": sanitize_symbol(req.symbol)} if req.symbol else {})]
        if pid == "sector_ranking":
            return [("get_sector_and_ranking", {"ranking_status": "ALL", "top_n": 5})]
        if pid == "metric_glossary":
            return [("get_metric_definition", {"query": clean_question or "screener"})]
        if pid == "risk_correlation":
            r_args: dict[str, Any] = {"symbol": default_sym, "days": 90}
            if req.compare_symbol:
                r_args["compare_symbol"] = sanitize_symbol(req.compare_symbol) or req.compare_symbol
            return [("get_risk_and_correlation", r_args)]
        if pid == "asset_filter":
            return [("screen_assets_by_filter", {"ranking_status": "RANKED", "min_ret_30d_pct": 0.0, "sort_by": "score", "limit": 8})]

    unknown = _detect_explicit_unknown_symbol(clean_question, snapshot)
    if unknown:
        return [("explain_screener_score", {"symbol": unknown})]
    if req.symbol:
        clean_req_sym = sanitize_symbol(req.symbol)
        if not clean_req_sym or clean_req_sym not in snapshot.symbols:
            return [("explain_screener_score", {"symbol": req.symbol})]

    q_low = clean_question.lower()
    syms = _extract_symbols(clean_question, snapshot, req.symbol)
    primary = syms[0] if syms else default_sym
    secondary = syms[1] if len(syms) > 1 else (sanitize_symbol(req.compare_symbol) if req.compare_symbol else None)
    hours = _extract_hours(clean_question, req.hours)

    planned: list[tuple[str, dict[str, Any]]] = []
    wants_filter = any(k in q_low for k in (
        "lọc", "tìm các mã", "tìm mã", "những mã nào", "mã nào có", "danh sách mã", "filter", "screen assets",
    ))

    if any(k in q_low for k in (
        "định nghĩa", "công thức", "quy tắc", "ý nghĩa", "phân biệt", "khác biệt",
        "formula", "definition", "glossary", "rule", "std_vol_5m", "5m", "grain", "null vs 0",
    )):
        planned.append(("get_metric_definition", {"query": clean_question}))
    if wants_filter:
        planned.append(("screen_assets_by_filter", _parse_filter_args(q_low, snapshot)))
    if not wants_filter and any(k in q_low for k in ("ngành", "sector", "top ", "leaderboard", "bảng xếp hạng", "mạnh nhất", "yếu nhất", "dẫn đầu")):
        sec_arg: dict[str, Any] = {"ranking_status": "ALL", "top_n": 5}
        if "ranked" in q_low and "partial" not in q_low:
            sec_arg["ranking_status"] = "RANKED"
        elif "partial" in q_low and "ranked" not in q_low:
            sec_arg["ranking_status"] = "PARTIAL"
        for s_row in snapshot.payload.get("sectors", []):
            s_name = str(s_row.get("sector") or "")
            if s_name and s_name.lower() in q_low:
                sec_arg["sector"] = s_name
                break
        planned.append(("get_sector_and_ranking", sec_arg))
    if not wants_filter and (
        any(k in q_low for k in ("rủi ro", "risk", "var", "cvar", "drawdown", "sụt giảm", "sma", "xu hướng", "beta"))
        or (
            any(k in q_low for k in ("tương quan", "correlation", "biến động", "volatility"))
            and not any(k in q_low for k in ("ngành", "sector"))
        )
    ):
        risk_args: dict[str, Any] = {"symbol": primary, "days": _extract_days_window(clean_question)}
        if secondary and secondary != primary:
            risk_args["compare_symbol"] = secondary
        planned.append(("get_risk_and_correlation", risk_args))
    if not wants_filter and any(k in q_low for k in ("partial", "ranked", "factor", "nhân tố", "screener", "điểm", "xếp hạng", "score", "4/6", "6/6")) and not any(name == "get_sector_and_ranking" for name, _ in planned):
        sc_args: dict[str, Any] = {"symbol": primary}
        if secondary and secondary != primary:
            sc_args["compare_symbol"] = secondary
        planned.append(("explain_screener_score", sc_args))
    if any(k in q_low for k in ("quality", "chất lượng", "fresh", "stale", "degraded", "độ mới", "sức khỏe", "pipeline", "okx", "lệch", "release", "coverage")):
        planned.append(("get_data_quality", {"symbol": syms[0]} if syms else {}))
    if not wants_filter and any(k in q_low for k in ("defi", "tvl", "fees", "phí", "doanh thu", "revenue", "option", "quyền chọn", "deribit", "iv", "open interest")):
        planned.append(("get_defi_and_options", {"symbol": primary}))
    q_flow_scrubbed = re.sub(r"(?:chênh\s+lệch\s+giá|lệch\s+giá|dự\s+báo\s+giá|đánh\s+giá)", " ", q_low)
    if not wants_filter and any(k in q_flow_scrubbed for k in ("flow", "dòng tiền", "orderflow", "taker", "mua chủ động", "bán chủ động", "volume", "giá", "price", "so sánh", "compare")):
        args_flow: dict[str, Any] = {"symbol": primary, "hours": hours}
        if secondary and secondary != primary:
            args_flow["compare_symbol"] = secondary
        planned.append(("get_market_orderflow", args_flow))

    if not planned and include_default_fallback:
        view = (req.active_view or "").strip().lower()
        if view in ("options", "defi"):
            planned = [("get_defi_and_options", {"symbol": primary})]
        elif view in ("risk", "correlation", "portfolio", "momentum"):
            planned = [("get_risk_and_correlation", {"symbol": primary, "days": 90})]
        elif view in ("flow", "radar", "terminal"):
            planned = [("get_market_orderflow", {"symbol": primary, "hours": hours})]
        elif view == "sectors":
            planned = [("get_sector_and_ranking", {"ranking_status": "ALL", "top_n": 5})]
        elif view == "screener":
            planned = [("screen_assets_by_filter", {"ranking_status": "RANKED", "sort_by": "score", "limit": 8})]
        elif view in ("health", "operations"):
            planned = [("get_data_quality", {})]
        elif view == "pipeline":
            planned = [("get_metric_definition", {"query": "screener"})]
        else:
            planned = [
                ("explain_screener_score", {"symbol": primary}),
                ("get_market_orderflow", {"symbol": primary, "hours": hours}),
            ]

    # Deduplicate while preserving order and enforce budget <= 4.
    seen: set[str] = set()
    unique: list[tuple[str, dict[str, Any]]] = []
    for name, args in planned:
        key = f"{name}:{json.dumps(args, sort_keys=True)}"
        if key not in seen:
            seen.add(key)
            unique.append((name, args))
    return unique[:4]


def _build_version_context(
    snapshot: HarnessSnapshot,
    *,
    provider: str,
    model: str,
) -> VersionContext:
    release_ids: dict[str, str] = {}
    publish_health: dict[str, str] = {}
    for scope, entry in snapshot.lineage.items():
        if isinstance(entry, dict):
            if entry.get("release_id"):
                release_ids[scope] = str(entry["release_id"])
            elif entry.get("slot"):
                release_ids[scope] = str(entry["slot"])
            if entry.get("publish_health"):
                publish_health[scope] = str(entry["publish_health"])
    return VersionContext(
        source="preview" if snapshot.source == "preview" else "serving",
        provider=provider,
        model=model,
        release_ids=release_ids,
        cutoffs=dict(snapshot.cutoffs),
        publish_health=publish_health,
    )


def _build_citations(evidence: list[ToolOutput], snapshot: HarnessSnapshot) -> list[dict[str, Any]]:
    seen: set[str] = set()
    citations: list[dict[str, Any]] = []
    scope_by_source = {
        "serving.screener_score": "daily",
        "serving.fact_price_daily": "daily",
        "serving.fact_protocol_fundamental": "daily",
        "serving.fact_defillama_history": "history",
        "serving.feature_orderflow_1h": "hourly",
        "serving.asset_baseline_7d": "hourly",
        "serving.pipeline_health": "ops",
        "serving.option_chain": "deribit",
    }
    for out in evidence:
        for src in out.sources:
            if src in seen:
                continue
            seen.add(src)
            scope = scope_by_source.get(src)
            entry = snapshot.lineage.get(scope, {}) if scope else {}
            citations.append({
                "source": src,
                "scope": scope,
                "release_id": entry.get("release_id") or entry.get("slot"),
                "as_of_utc": snapshot.cutoffs.get(scope) if scope else None,
                "publish_health": entry.get("publish_health"),
            })
    return citations


def _build_related_links(evidence: list[ToolOutput]) -> list[dict[str, Any]]:
    links: list[dict[str, Any]] = []
    seen: set[tuple[str, str | None]] = set()

    def _add(hash_id: str, label_vi: str, label_en: str, symbol: str | None = None) -> None:
        key = (hash_id, symbol)
        if key not in seen:
            seen.add(key)
            item: dict[str, Any] = {"hash": hash_id, "label_vi": label_vi, "label_en": label_en}
            if symbol:
                item["symbol"] = symbol
            links.append(item)

    for out in evidence:
        if out.status == "rejected":
            continue
        if out.tool_name == "explain_screener_score":
            sym = out.metrics.get("symbol")
            _add("screener", "Mở Bộ lọc tài sản", "Open Screener")
            if isinstance(sym, str) and sym:
                _add("asset", f"Hồ sơ {sym}", f"{sym} Profile", sym)
        elif out.tool_name == "get_market_orderflow":
            prim = out.metrics.get("primary") or {}
            sym = prim.get("symbol") if isinstance(prim, dict) else None
            _add("flow", "Mở Dòng tiền 1H", "Open Orderflow", sym if isinstance(sym, str) else None)
            if isinstance(sym, str) and sym:
                _add("terminal", f"Biểu đồ {sym}", f"{sym} Chart", sym)
        elif out.tool_name == "get_defi_and_options":
            sym = out.metrics.get("symbol")
            _add("defi", "Mở Chỉ số DeFi", "Open DeFi")
            if out.metrics.get("deribit_options"):
                _add("options", f"Quyền chọn {sym}", f"{sym} Options")
        elif out.tool_name == "get_sector_and_ranking":
            _add("sectors", "Mở Phân tích ngành", "Open Sectors")
            _add("screener", "Mở Bộ lọc tài sản", "Open Screener")
        elif out.tool_name == "get_data_quality":
            _add("health", "Mở Chất lượng dữ liệu", "Open Data Health")
            _add("operations", "Mở Hệ thống vận hành", "Open Operations")
        elif out.tool_name == "get_metric_definition":
            _add("pipeline", "Mở Luồng dữ liệu & Catalog", "Open Data Flow & Catalog")
        elif out.tool_name == "get_risk_and_correlation":
            sym = out.metrics.get("symbol")
            _add("risk", "Mở Rủi ro tài sản", "Open Asset Risk", sym if isinstance(sym, str) else None)
            _add("correlation", "Mở Tương quan tài sản", "Open Correlations")
        elif out.tool_name == "screen_assets_by_filter":
            _add("screener", "Mở Bộ lọc tài sản", "Open Screener")
            if out.rows and isinstance(out.rows[0].get("symbol"), str):
                lead = str(out.rows[0]["symbol"])
                _add("asset", f"Hồ sơ {lead}", f"{lead} Profile", lead)
    return links[:4]


def _build_follow_ups(evidence: list[ToolOutput]) -> list[dict[str, str]]:
    """Generate 2-3 zero-token deterministic deep-dive follow-up prompts from verified evidence."""
    items: list[dict[str, str]] = []
    seen: set[str] = set()

    def _add(label_vi: str, label_en: str, q_vi: str, q_en: str) -> None:
        if q_vi not in seen:
            seen.add(q_vi)
            items.append({"label_vi": label_vi, "label_en": label_en, "question_vi": q_vi, "question_en": q_en})

    for out in evidence:
        if out.status == "rejected":
            continue
        if out.tool_name == "explain_screener_score":
            sym = str(out.metrics.get("symbol") or "BTC")
            sector = str(out.metrics.get("sector") or "")
            if out.metrics.get("ranking_status") == "PARTIAL":
                _add(
                    f"Kiểm tra DeFi của {sym}",
                    f"Check {sym} DeFi snapshot",
                    f"Phân tích chỉ số DeFi thực thu và lịch sử 90 ngày của {sym}",
                    f"Analyze {sym} live DeFi snapshot vs 90-day history",
                )
            if sector:
                _add(
                    f"So với Top ngành {sector}",
                    f"Compare vs Top {sector}",
                    f"Top 3 mã RANKED và Top 3 mã PARTIAL của ngành {sector}",
                    f"Top 3 RANKED and Top 3 PARTIAL assets in {sector}",
                )
            _add(
                f"Xem dòng tiền 24h của {sym}",
                f"Inspect {sym} 24h orderflow",
                f"Phân tích dòng tiền 24h và phân bổ phiên của {sym}",
                f"Analyze 24h orderflow and session breakdown for {sym}",
            )
        elif out.tool_name == "get_market_orderflow":
            prim = out.metrics.get("primary") if isinstance(out.metrics.get("primary"), dict) else {}
            sym = str(prim.get("symbol") or "BTC")
            _add(
                f"Giải thích điểm Screener {sym}",
                f"Explain {sym} Screener score",
                f"Giải thích điểm Screener 6 nhân tố và trạng thái xếp hạng của {sym}",
                f"Explain 6-factor Screener score and ranking status for {sym}",
            )
            if any(w.startswith(("DEGRADED_", "MISSING_HOURLY_BARS")) for w in out.warnings):
                _add(
                    f"Kiểm tra chất lượng & gap của {sym}",
                    f"Inspect {sym} data quality & gaps",
                    f"Kiểm tra độ mới dữ liệu và cảnh báo DEGRADED của {sym}",
                    f"Check data freshness and DEGRADED alerts for {sym}",
                )
        elif out.tool_name == "get_defi_and_options":
            sym = str(out.metrics.get("symbol") or "ETH")
            _add(
                f"Dòng tiền 24h của {sym}",
                f"{sym} 24h orderflow",
                f"Phân tích dòng tiền 24h của {sym}",
                f"Analyze 24h spot orderflow for {sym}",
            )
            _add(
                "Quy tắc snapshot vs lịch sử 90N",
                "Snapshot vs 90D history rule",
                "Giải thích sự khác biệt giữa DeFi snapshot thực thu và lịch sử 90 ngày",
                "Explain live DeFi snapshots vs 90-day reconstructed history",
            )
        elif out.tool_name == "get_sector_and_ranking":
            top_ranked = out.metrics.get("top_ranked") or []
            if isinstance(top_ranked, list) and top_ranked and top_ranked[0].get("symbol"):
                lead_sym = str(top_ranked[0]["symbol"])
                _add(
                    f"Chi tiết 6 nhân tố của {lead_sym}",
                    f"6-factor breakdown for {lead_sym}",
                    f"Giải thích điểm Screener 6 nhân tố của {lead_sym}",
                    f"Explain 6-factor Screener score for {lead_sym}",
                )
            _add(
                "Kiểm tra sức khỏe dữ liệu",
                "Check Serving data health",
                "Kiểm tra độ mới dữ liệu và sức khỏe release hiện tại",
                "Check current data freshness and release health",
            )
        elif out.tool_name == "get_data_quality":
            deg_sym = None
            for row in out.rows:
                syms = row.get("degraded_symbols")
                if isinstance(syms, list) and syms:
                    deg_sym = str(syms[0])
                    break
            if deg_sym:
                _add(
                    f"Xem dòng tiền & giờ thiếu của {deg_sym}",
                    f"Inspect {deg_sym} flow & missing hours",
                    f"Phân tích dòng tiền 24h và giờ thiếu của {deg_sym}",
                    f"Analyze 24h flow and missing hours for {deg_sym}",
                )
            _add(
                "Ngành mạnh nhất 30 ngày qua",
                "Strongest sectors (30D)",
                "Ngành nào mạnh nhất 30 ngày qua và top 3 mã RANKED?",
                "Which sector leads over 30D and what are the top 3 RANKED assets?",
            )
        elif out.tool_name == "get_risk_and_correlation":
            sym = str(out.metrics.get("symbol") or "BTC")
            _add(
                f"Giải thích điểm Screener {sym}",
                f"Explain {sym} Screener score",
                f"Giải thích điểm Screener 6 nhân tố của {sym}",
                f"Explain 6-factor Screener score for {sym}",
            )
            _add(
                f"Dòng tiền 24h của {sym}",
                f"{sym} 24h orderflow",
                f"Phân tích dòng tiền 24h và phân bổ phiên của {sym}",
                f"Analyze 24h orderflow and session breakdown for {sym}",
            )
        elif out.tool_name == "screen_assets_by_filter":
            if out.rows and out.rows[0].get("symbol"):
                lead = str(out.rows[0]["symbol"])
                _add(
                    f"Phân tích rủi ro & VaR của {lead}",
                    f"{lead} risk & VaR",
                    f"Phân tích rủi ro VaR 95%, Max Drawdown 90 ngày và tương quan BTC của {lead}",
                    f"Analyze 90D Max Drawdown, VaR 95%, and BTC correlation for {lead}",
                )
            _add(
                "Xếp hạng ngành mạnh nhất 30N",
                "Top 30D sectors",
                "Ngành nào mạnh nhất 30 ngày qua và top 3 mã RANKED vs PARTIAL?",
                "Which sector leads over 30D and top 3 RANKED vs PARTIAL assets?",
            )
    return items[:3]


def _build_chart_specs(evidence: list[ToolOutput]) -> list[dict[str, Any]]:
    """Build strictly typed, non-executable ECharts data specs directly from verified ToolOutputs."""
    specs: list[dict[str, Any]] = []
    for out in evidence:
        if out.status == "rejected":
            continue
        if out.tool_name == "get_market_orderflow":
            prim = out.metrics.get("primary") if isinstance(out.metrics.get("primary"), dict) else None
            comp = out.metrics.get("comparison") if isinstance(out.metrics.get("comparison"), dict) else None
            if prim and comp:
                specs.append({
                    "kind": "bar",
                    "title_vi": f"Dòng tiền ròng {prim.get('window_hours_requested', 24)}h (USD)",
                    "title_en": f"{prim.get('window_hours_requested', 24)}H Net Taker Flow (USD)",
                    "unit": "USD",
                    "categories": [str(prim.get("symbol")), str(comp.get("symbol"))],
                    "values": [
                        round(float(prim.get("total_net_flow_usd") or 0.0), 2),
                        round(float(comp.get("total_net_flow_usd") or 0.0), 2),
                    ],
                })
            elif prim and isinstance(prim.get("sessions"), dict) and prim["sessions"]:
                ordered = [s for s in ("Asia", "Europe", "US") if s in prim["sessions"]]
                if ordered:
                    specs.append({
                        "kind": "bar",
                        "title_vi": f"Dòng tiền ròng theo phiên · {prim.get('symbol')} (USD)",
                        "title_en": f"Net Taker Flow by Session · {prim.get('symbol')} (USD)",
                        "unit": "USD",
                        "categories": ordered,
                        "values": [round(float(prim["sessions"][s].get("net_flow_usd") or 0.0), 2) for s in ordered],
                    })
        elif out.tool_name == "get_sector_and_ranking":
            sectors = out.metrics.get("sectors") or []
            if isinstance(sectors, list) and len(sectors) >= 2:
                valid = [s for s in sectors if s.get("sector") and s.get("avg_ret_30d") is not None][:8]
                if valid:
                    specs.append({
                        "kind": "bar",
                        "title_vi": "Lợi suất trung bình 30 ngày theo ngành (%)",
                        "title_en": "30D Average Return by Sector (%)",
                        "unit": "%",
                        "categories": [str(s["sector"]) for s in valid],
                        "values": [round(float(s["avg_ret_30d"]) * 100.0, 2) for s in valid],
                    })
        elif out.tool_name == "explain_screener_score" and out.metrics.get("detail_level") == "full_percentiles":
            pts = [r for r in out.rows if r.get("percentile") is not None]
            if pts:
                specs.append({
                    "kind": "bar",
                    "title_vi": f"Phân vị nhân tố Screener · {out.metrics.get('symbol')} (%)",
                    "title_en": f"Screener Factor Percentiles · {out.metrics.get('symbol')} (%)",
                    "unit": "%",
                    "categories": [str(r["factor"]).split(" (")[0] for r in pts],
                    "values": [round(float(r["percentile"]) * 100.0, 1) for r in pts],
                })
        elif out.tool_name == "get_defi_and_options" and isinstance(out.metrics.get("deribit_options"), dict):
            opt = out.metrics["deribit_options"]
            if opt.get("call_oi") is not None and opt.get("put_oi") is not None:
                specs.append({
                    "kind": "bar",
                    "title_vi": f"Vị thế mở Deribit · {opt.get('currency')} (OI)",
                    "title_en": f"Deribit Open Interest · {opt.get('currency')} (OI)",
                    "unit": "OI",
                    "categories": ["Call OI", "Put OI"],
                    "values": [round(float(opt["call_oi"]), 2), round(float(opt["put_oi"]), 2)],
                })
        elif out.tool_name == "get_risk_and_correlation" and out.rows:
            risk_pts = [
                (str(r["metric"]), float(r["value_pct"]))
                for r in out.rows
                if r.get("value_pct") is not None and str(r.get("metric", "")).startswith(("Return", "Max Drawdown", "Historical VaR", "CVaR"))
            ]
            if risk_pts:
                specs.append({
                    "kind": "bar",
                    "title_vi": f"Rủi ro & Lợi suất · {out.metrics.get('symbol')} (%)",
                    "title_en": f"Risk & Return Profile · {out.metrics.get('symbol')} (%)",
                    "unit": "%",
                    "categories": [p[0].replace("Historical ", "").replace(" (1D)", "") for p in risk_pts],
                    "values": [round(p[1], 2) for p in risk_pts],
                })
        elif out.tool_name == "screen_assets_by_filter" and len(out.rows) >= 2:
            sort_by = str((out.metrics.get("filters_applied") or {}).get("sort_by") or "score")
            col_map = {
                "score": ("score", "Score", 100.0),
                "ret_30d": ("ret_30d_pct", "%", 1.0),
                "ret_7d": ("ret_7d_pct", "%", 1.0),
                "vol_30d_ann": ("vol_30d_pct", "%", 1.0),
                "buy_share_7d": ("buy_share_7d_pct", "%", 1.0),
                "tvl_usd": ("tvl_usd", "USD", 1.0),
                "fees_30d_usd": ("fees_30d_usd", "USD", 1.0),
                "beta": ("beta", "Beta", 1.0),
            }
            col, unit, mult = col_map.get(sort_by, ("score", "Score", 100.0))
            pts = [(str(r["symbol"]), float(r[col]) * mult) for r in out.rows[:8] if r.get(col) is not None]
            if len(pts) >= 2:
                specs.append({
                    "kind": "bar",
                    "title_vi": f"Kết quả lọc tài sản theo {sort_by} ({unit})",
                    "title_en": f"Screened Assets by {sort_by} ({unit})",
                    "unit": unit,
                    "categories": [p[0] for p in pts],
                    "values": [round(p[1], 2) for p in pts],
                })
    return specs[:2]


def _merge_warnings(evidence: list[ToolOutput], extra: list[str] | None = None) -> list[str]:
    merged: list[str] = []
    for item in [*(extra or []), *(w for out in evidence for w in out.warnings)]:
        if item not in merged:
            merged.append(item)
    return merged


def _compact_evidence_for_llm(evidence: list[ToolOutput]) -> str:
    """Serialize compact evidence without duplicating metrics & rows to cut synthesis tokens by ~55%."""
    compact: list[dict[str, Any]] = []
    for out in evidence:
        item: dict[str, Any] = {
            "tool": out.tool_name,
            "status": out.status,
            "metrics": out.metrics,
        }
        if out.warnings:
            item["warnings"] = out.warnings
        if out.tool_name in ("explain_screener_score", "get_metric_definition", "get_data_quality", "screen_assets_by_filter") and out.rows:
            item["rows"] = out.rows[:10] if out.tool_name == "screen_assets_by_filter" else out.rows[:6]
        compact.append(item)
    return json.dumps(compact, ensure_ascii=False, separators=(",", ":"), default=str)


def _deterministic_answer(evidence: list[ToolOutput], language: str) -> str:
    parts = [
        (out.summary_en if language == "en" else out.summary_vi).strip()
        for out in evidence
    ]
    return "\n\n".join(p for p in parts if p)


class QuantCopilotEngine:
    """Bounded single-agent harness orchestrator with optional BYOK LLM synthesis."""

    def __init__(
        self,
        *,
        cache: ReleaseKeyedToolCache | None = None,
        transport: TransportFn | None = None,
    ) -> None:
        self.cache = cache or ReleaseKeyedToolCache(max_entries=128)
        self.transport = transport

    def _run_tools(
        self,
        planned: list[tuple[str, dict[str, Any]]],
        snapshot: HarnessSnapshot,
        ctx: RequestContext,
        now_utc: datetime,
    ) -> tuple[list[ToolOutput], list[ToolCallRecord]]:
        evidence: list[ToolOutput] = []
        records: list[ToolCallRecord] = []
        for tool_name, args in planned[: ctx.tool_call_budget]:
            start = perf_counter()
            if tool_name not in ALLOWED_TOOLS:
                out = execute_tool(tool_name, args, snapshot, now_utc=now_utc)
                records.append(ToolCallRecord(
                    tool_name=tool_name,
                    arguments=args,
                    status=out.status,
                    cached=False,
                    duration_ms=round((perf_counter() - start) * 1000, 2),
                    warnings=list(out.warnings),
                ))
                evidence.append(out)
                continue

            # Do not cache time-sensitive clock freshness checks across different wall-clock minutes.
            cacheable = tool_name != "get_data_quality"
            cached_out = self.cache.get(snapshot.revision_key, tool_name, args) if cacheable else None
            if cached_out is not None:
                out = cached_out
                was_cached = True
            else:
                out = execute_tool(tool_name, args, snapshot, now_utc=now_utc)
                was_cached = False
                if cacheable and out.status in ("ok", "partial"):
                    self.cache.set(snapshot.revision_key, tool_name, args, out)

            records.append(ToolCallRecord(
                tool_name=tool_name,
                arguments=args,
                status=out.status,
                cached=was_cached,
                duration_ms=round((perf_counter() - start) * 1000, 2),
                warnings=list(out.warnings),
            ))
            evidence.append(out)
        return evidence, records

    def stream_events(
        self,
        req: CopilotRequest,
        snapshot: HarnessSnapshot,
        *,
        api_key: str | None = None,
        provider: str | None = None,
        model: str | None = None,
        now_utc: datetime | None = None,
        ctx: RequestContext | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield live SSE-friendly step events ending with a complete grounded CopilotResponse."""
        t0 = perf_counter()
        req_ctx = ctx or RequestContext()
        ref_now = now_utc or datetime.now(UTC)

        clean_q, reject_code = screen_question(req.question)
        if reject_code:
            msg = (
                "Yêu cầu bị từ chối theo chính sách chỉ đọc và bảo mật của QuantVision Copilot."
                if req.language == "vi"
                else "Request rejected by QuantVision Copilot read-only security policy."
            )
            resp = CopilotResponse(
                request_id=req_ctx.request_id,
                mode="rejected",
                answer=msg,
                warnings=[reject_code],
                versions=_build_version_context(snapshot, provider="policy-guard", model="rule-engine"),
                latency_ms=round((perf_counter() - t0) * 1000, 2),
            )
            yield {"type": "result", "data": resp.model_dump()}
            return

        if not clean_q and not req.preset_id:
            msg = (
                "Vui lòng nhập câu hỏi hoặc chọn một gợi ý nhanh."
                if req.language == "vi"
                else "Please enter a question or select a quick preset."
            )
            resp = CopilotResponse(
                request_id=req_ctx.request_id,
                mode="rejected",
                answer=msg,
                warnings=["EMPTY_QUESTION"],
                versions=_build_version_context(snapshot, provider="policy-guard", model="rule-engine"),
                latency_ms=round((perf_counter() - t0) * 1000, 2),
            )
            yield {"type": "result", "data": resp.model_dump()}
            return

        use_llm = bool((api_key or "").strip()) and not req.preset_id
        resolved_provider = "deterministic"
        resolved_model = "rule-engine"

        if use_llm:
            try:
                resolved_provider, _, resolved_model, _ = validate_provider_and_model(provider, model)
            except ProviderPolicyError as exc:
                resp = CopilotResponse(
                    request_id=req_ctx.request_id,
                    mode="rejected",
                    answer=str(exc),
                    warnings=[exc.code],
                    versions=_build_version_context(snapshot, provider="policy-guard", model="rule-engine"),
                    latency_ms=round((perf_counter() - t0) * 1000, 2),
                )
                yield {"type": "result", "data": resp.model_dump()}
                return

        planned: list[tuple[str, dict[str, Any]]] = []
        fallback_reason: str | None = None
        extra_warnings: list[str] = []
        prompt_tokens = 0
        completion_tokens = 0

        # Fail-closed early unknown-symbol gate: never burn a user's BYOK quota on out-of-universe tickers.
        early_unknown = None
        if not req.preset_id:
            early_unknown = _detect_explicit_unknown_symbol(clean_q, snapshot)
            if not early_unknown and req.symbol:
                clean_req_sym = sanitize_symbol(req.symbol)
                if not clean_req_sym or clean_req_sym not in snapshot.symbols:
                    early_unknown = req.symbol
        if early_unknown:
            use_llm = False
            planned = [("explain_screener_score", {"symbol": early_unknown})]

        if use_llm:
            yield {
                "type": "status",
                "step": "routing",
                "content": (
                    f"Đang chọn công cụ đọc Serving qua {resolved_provider} ({resolved_model})…"
                    if req.language == "vi"
                    else f"Selecting Serving tools via {resolved_provider} ({resolved_model})…"
                ),
            }
            compact_history = [{"role": t.role, "content": t.content[:240]} for t in req.history[-2:]]
            user_prompt = clean_q
            ctx_tags: list[str] = []
            if req.symbol:
                ctx_tags.append(f"symbol={req.symbol}")
            if req.active_view and req.active_view.strip().lower() in _ACTIVE_VIEWS:
                ctx_tags.append(f"view={req.active_view.strip().lower()}")
            if ctx_tags:
                user_prompt = f"[Active UI: {', '.join(ctx_tags)}] {clean_q}"
            try:
                call1 = call_llm(
                    provider=resolved_provider,
                    model=resolved_model,
                    api_key=api_key or "",
                    system_prompt=TOOL_SELECTOR_SYSTEM_PROMPT,
                    messages=[*compact_history, {"role": "user", "content": user_prompt}],
                    tools=TOOL_DECLARATIONS,
                    timeout_s=req_ctx.timeout_ms / 1000.0,
                    transport=self.transport,
                )
                prompt_tokens += int(call1.usage.get("prompt_tokens", 0))
                completion_tokens += int(call1.usage.get("completion_tokens", 0))
                seen_llm_calls: set[str] = set()
                for tc in call1.tool_calls[: req_ctx.tool_call_budget]:
                    name = str(tc.get("name", ""))
                    args = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}
                    if name in ALLOWED_TOOLS:
                        call_key = f"{name}:{json.dumps(args, sort_keys=True, default=str)}"
                        if call_key not in seen_llm_calls:
                            seen_llm_calls.add(call_key)
                            planned.append((name, args))
                    else:
                        extra_warnings.append(f"REJECTED_LLM_TOOL:{name}")
            except LLMProviderError as exc:
                fallback_reason = exc.code
                extra_warnings.append(f"LLM_FALLBACK:{exc.code}")
                use_llm = False

            # Model-agnostic Hybrid Tool Completion: fill explicitly requested domain tools missed by weaker models.
            if planned and len(planned) < req_ctx.tool_call_budget:
                det_required = plan_deterministic_tools(
                    req, clean_q, snapshot, include_default_fallback=False
                )
                chosen_names = {name for name, _ in planned}
                for det_name, det_args in det_required:
                    if len(planned) >= req_ctx.tool_call_budget:
                        break
                    if det_name not in chosen_names:
                        planned.append((det_name, det_args))
                        chosen_names.add(det_name)

        if not planned:
            yield {
                "type": "status",
                "step": "routing",
                "content": (
                    "Đang xác định công cụ dữ liệu Serving…"
                    if req.language == "vi"
                    else "Selecting deterministic Serving tools…"
                ),
            }
            planned = plan_deterministic_tools(req, clean_q, snapshot)

        yield {
            "type": "status",
            "step": "tools",
            "content": (
                f"Đang đọc {len(planned)} công cụ trên snapshot {snapshot.source}…"
                if req.language == "vi"
                else f"Executing {len(planned)} read-only tool(s) on {snapshot.source} snapshot…"
            ),
            "tools": [name for name, _ in planned],
        }

        evidence, records = self._run_tools(planned, snapshot, req_ctx, ref_now)
        for rec in records:
            yield {"type": "tool_result", "data": rec.model_dump()}

        all_rejected = bool(evidence) and all(out.status == "rejected" for out in evidence)
        answer = ""
        mode: str = "deterministic"

        if use_llm and not all_rejected:
            yield {
                "type": "status",
                "step": "synthesizing",
                "content": (
                    "Đang tổng hợp câu trả lời từ bằng chứng đã kiểm chứng…"
                    if req.language == "vi"
                    else "Synthesizing grounded answer from verified evidence…"
                ),
            }
            evidence_json = _compact_evidence_for_llm(evidence)
            synth_prompt = f"Q: {clean_q}\nTOOL_EVIDENCE: {evidence_json}"
            try:
                call2 = call_llm(
                    provider=resolved_provider,
                    model=resolved_model,
                    api_key=api_key or "",
                    system_prompt=(
                        SYNTHESIS_SYSTEM_PROMPT_EN if req.language == "en" else SYNTHESIS_SYSTEM_PROMPT_VI
                    ),
                    messages=[{"role": "user", "content": synth_prompt}],
                    tools=None,
                    timeout_s=req_ctx.timeout_ms / 1000.0,
                    transport=self.transport,
                )
                prompt_tokens += int(call2.usage.get("prompt_tokens", 0))
                completion_tokens += int(call2.usage.get("completion_tokens", 0))
                if call2.text:
                    answer = redact_secrets(call2.text)
                    mode = "llm_grounded"
                    ungrounded = verify_numeric_grounding(
                        answer,
                        [out.model_dump(exclude={"summary_vi", "summary_en"}) for out in evidence],
                    )
                    if ungrounded:
                        extra_warnings.append("UNGROUNDED_NUMBER_CHECK")
                else:
                    fallback_reason = "empty_synthesis"
                    extra_warnings.append("LLM_FALLBACK:empty_synthesis")
            except LLMProviderError as exc:
                fallback_reason = exc.code
                extra_warnings.append(f"LLM_FALLBACK:{exc.code}")

        if not answer:
            answer = _deterministic_answer(evidence, req.language)
            if all_rejected:
                mode = "rejected"
            elif fallback_reason:
                mode = "fallback_deterministic"
            else:
                mode = "deterministic"

        warnings = _merge_warnings(evidence, extra_warnings)
        citations = _build_citations(evidence, snapshot)
        related_links = _build_related_links(evidence)
        follow_ups = _build_follow_ups(evidence)
        chart_specs = _build_chart_specs(evidence)
        versions = _build_version_context(
            snapshot,
            provider=resolved_provider if mode == "llm_grounded" else "deterministic",
            model=resolved_model if mode == "llm_grounded" else "rule-engine",
        )
        token_usage = (
            {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            }
            if (prompt_tokens or completion_tokens)
            else {}
        )
        resp = CopilotResponse(
            request_id=req_ctx.request_id,
            mode=mode,  # type: ignore[arg-type]
            answer=answer,
            warnings=warnings,
            evidence=evidence,
            tool_calls=records,
            citations=citations,
            related_links=related_links,
            follow_ups=follow_ups,
            chart_specs=chart_specs,
            versions=versions,
            token_usage=token_usage,
            latency_ms=round((perf_counter() - t0) * 1000, 2),
            fallback_reason=fallback_reason,
        )
        yield {"type": "result", "data": resp.model_dump()}

    def ask(
        self,
        req: CopilotRequest,
        snapshot: HarnessSnapshot,
        *,
        api_key: str | None = None,
        provider: str | None = None,
        model: str | None = None,
        now_utc: datetime | None = None,
        ctx: RequestContext | None = None,
    ) -> CopilotResponse:
        final_payload: dict[str, Any] | None = None
        for event in self.stream_events(
            req,
            snapshot,
            api_key=api_key,
            provider=provider,
            model=model,
            now_utc=now_utc,
            ctx=ctx,
        ):
            if event.get("type") == "result":
                final_payload = event["data"]
        assert final_payload is not None
        return CopilotResponse.model_validate(final_payload)
