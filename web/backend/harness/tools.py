"""Five controlled read-only tools operating on verified Serving snapshots and static catalog metadata."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from functools import lru_cache
import json
from pathlib import Path
from typing import Any

from web.backend.harness.contracts import ToolOutput
from web.backend.harness.safety import canonicalize_text, sanitize_symbol
from web.backend.harness.snapshot_reader import HarnessSnapshot

CATALOG_PATH = Path(__file__).resolve().with_name("catalog.json")

# Matches dbt/models/gold/screener_score.sql exact integer weights (sum = 100).
SCREENER_FACTORS: tuple[tuple[str, str, int, str], ...] = (
    ("rank_momentum", "Momentum (30D Return)", 20, "market"),
    ("rank_taker_flow", "Taker Flow (7D Avg Buy Share)", 20, "market"),
    ("rank_liquidity", "Liquidity (30D Avg Quote Vol)", 15, "market"),
    ("rank_low_vol", "Low Volatility (30D Ann Vol, inverted)", 15, "market"),
    ("rank_fees", "Protocol Fees (30D USD)", 15, "defi"),
    ("rank_fee_tvl", "Annualized Fees / TVL", 15, "defi"),
)

# Matches src/ops/watchdog.py and scripts/lineage.py SLA thresholds.
SCOPE_SLA_HOURS: dict[str, int] = {
    "hourly": 3,
    "ops": 3,
    "deribit": 3,
    "daily": 30,
    "history": 54,
}

BUSINESS_RULES: dict[str, dict[str, str]] = {
    "screener_score": {
        "title": "Quy tắc chấm điểm Screener 6 nhân tố (screener_score)",
        "summary_vi": (
            "6 nhân tố nội ngành gồm Momentum 20%, Taker Flow 20%, Liquidity 15%, Low Volatility 15%, "
            "Fees 30D 15%, và Fee/TVL 15%. Mã đủ 6/6 nhân tố là RANKED; mã có >=3 nhân tố thị trường "
            "nhưng thiếu nhân tố DeFi là PARTIAL (chỉ chia tổng trọng số các nhân tố sẵn có, không điền 0). "
            "RANKED và PARTIAL được xếp hạng nội ngành (sector_rank) riêng biệt."
        ),
        "summary_en": (
            "Six within-sector percentile factors: Momentum 20%, Taker Flow 20%, Liquidity 15%, "
            "Low Volatility 15%, 30D Fees 15%, and Fee/TVL 15%. 6/6 factors = RANKED; >=3 market factors "
            "with missing DeFi factors = PARTIAL (re-normalized by available weight, never zero-filled). "
            "RANKED and PARTIAL receive separate sector_rank partitions."
        ),
    },
    "null_vs_zero": {
        "title": "Phân biệt NULL và 0 trong dữ liệu DeFi & Orderflow",
        "summary_vi": (
            "NULL biểu thị thiếu dữ liệu, mẫu số bằng 0, snapshot cũ (STALE) hoặc mã không áp dụng "
            "(NON_DEFI_OR_UNMAPPED). Giá trị 0 là quan sát thực bằng 0. Pipeline cấm ép NULL thành 0."
        ),
        "summary_en": (
            "NULL denotes missing data, zero denominator, stale snapshot, or non-applicable mapping "
            "(NON_DEFI_OR_UNMAPPED). Zero represents an actual observed zero. NULL is never coerced to 0."
        ),
    },
    "defi_snapshot_vs_history": {
        "title": "Phân biệt DeFi Snapshot thực thu và Lịch sử hồi cứu 90 ngày",
        "summary_vi": (
            "fact_protocol_fundamental lưu snapshot thu thực theo ngày UTC (dùng chấm Screener). "
            "fact_defillama_history là chuỗi 90 ngày tải hồi cứu có thể bị nguồn điều chỉnh lại, "
            "chỉ dùng phân tích mô tả và không dùng thay thế bằng chứng point-in-time."
        ),
        "summary_en": (
            "fact_protocol_fundamental stores live captured daily UTC snapshots (used by Screener). "
            "fact_defillama_history is a 90-day reconstructed retrospective series subject to upstream "
            "revisions and must never substitute for point-in-time snapshot evidence."
        ),
    },
    "vol_5m_estimate": {
        "title": "Giới hạn ước tính 5 phút (avg_vol_5m_usd, std_vol_5m_usd)",
        "summary_vi": (
            "avg_vol_5m_usd và std_vol_5m_usd trong asset_baseline_7d chỉ là ước tính tuyến tính chia 12 từ nến 1H "
            "phục vụ hiển thị Radar; không phản ánh phương sai 5 phút thực và bị loại khỏi tập feature ML."
        ),
        "summary_en": (
            "avg_vol_5m_usd and std_vol_5m_usd in asset_baseline_7d are display-only 1H/12 linear estimates; "
            "they do not measure true 5-minute variance and are excluded from ML features."
        ),
    },
    "degraded_publish": {
        "title": "Chính sách công bố HEALTHY / DEGRADED / FAILED (v0.0.5.2)",
        "summary_vi": (
            "100% mã hợp lệ -> HEALTHY. Độ phủ >=90% (45-49/50 mã) với lỗi cô lập theo mã -> DEGRADED "
            "(công bố phần đạt và gắn danh sách degraded_symbols để cảnh báo stale). Dưới 90% hoặc lỗi schema/WAP -> FAILED (giữ release tốt trước)."
        ),
        "summary_en": (
            "100% valid symbols -> HEALTHY. >=90% coverage (45-49/50) with isolated per-symbol gaps -> DEGRADED "
            "(publishes healthy cohort and records degraded_symbols). Below 90% or schema/WAP failure -> FAILED (retains prior good release)."
        ),
    },
}

TOOL_DECLARATIONS: list[dict[str, Any]] = [
    {
        "name": "explain_screener_score",
        "description": (
            "Explain a crypto asset's QuantVision Screener score, 6-factor percentiles/weights, "
            "sector rank, and exact reason for RANKED, PARTIAL, or NOT_RANKABLE status."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "symbol": {
                    "type": "string",
                    "description": "Canonical ticker symbol in the 50-asset universe (e.g. BTC, ETH, SOL).",
                }
            },
            "required": ["symbol"],
        },
    },
    {
        "name": "get_market_orderflow",
        "description": (
            "Fetch daily price performance, OKX spread, and closed 1H Binance Spot orderflow "
            "(net taker flow, buy share, missing hours, Asia/Europe/US sessions) for a symbol, "
            "optionally comparing with a second symbol."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "symbol": {"type": "string", "description": "Primary asset ticker (e.g. BTC, ETH)."},
                "hours": {
                    "type": "integer",
                    "description": "Trailing hourly window in hours (1 to 168, default 24).",
                },
                "compare_symbol": {
                    "type": "string",
                    "description": "Optional second asset ticker for side-by-side comparison.",
                },
            },
            "required": ["symbol"],
        },
    },
    {
        "name": "get_defi_and_options",
        "description": (
            "Fetch DeFi fundamentals separating live captured snapshots from 90-day reconstructed history "
            "(preserving NULL vs 0), plus Deribit options chain summary (Call/Put OI, ATM IV) for BTC/ETH."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "symbol": {"type": "string", "description": "Asset ticker (e.g. ETH, AAVE, BTC)."},
            },
            "required": ["symbol"],
        },
    },
    {
        "name": "get_data_quality",
        "description": (
            "Inspect live UTC data freshness vs SLA per scope, Serving release_health "
            "(HEALTHY/DEGRADED, coverage %, degraded symbols), Ops freshness counts, and Binance/OKX >1% spreads."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "symbol": {
                    "type": "string",
                    "description": "Optional asset ticker to filter freshness and OKX spread anomalies.",
                },
            },
            "required": [],
        },
    },
    {
        "name": "get_sector_and_ranking",
        "description": (
            "Rank sectors by 30D/7D return and taker buy share, find top correlated sector pairs, "
            "and list top-N Screener assets strictly separating RANKED (6/6) from PARTIAL (3-5/6) cohorts."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "sector": {
                    "type": "string",
                    "description": "Optional sector name filter (e.g. Layer1, DeFi, Layer2, Infrastructure, AI).",
                },
                "ranking_status": {
                    "type": "string",
                    "enum": ["ALL", "RANKED", "PARTIAL"],
                    "description": "Cohort filter: ALL (returned separately), RANKED (6/6 only), or PARTIAL.",
                },
                "top_n": {
                    "type": "integer",
                    "description": "Number of top assets per cohort (1 to 15, default 5).",
                },
            },
            "required": [],
        },
    },
    {
        "name": "get_metric_definition",
        "description": (
            "Look up official QuantVision view grains, column units, dbt lineage, SLA hours, "
            "and business rules (6-factor Screener, PARTIAL vs RANKED, NULL vs 0, 5m ML exclusion)."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Metric, column, view name, or business rule keyword.",
                },
            },
            "required": ["query"],
        },
    },
]


@lru_cache(maxsize=1)
def load_catalog() -> dict[str, Any]:
    if not CATALOG_PATH.is_file():
        return {"parents": {}, "views": {}}
    return json.loads(CATALOG_PATH.read_text(encoding="utf-8"))


def _parse_iso_utc(value: Any) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _fmt_pct(val: float | None, decimals: int = 2) -> str:
    if val is None:
        return "NULL"
    return f"{val * 100:.{decimals}f}%"


def _fmt_usd(val: float | None) -> str:
    if val is None:
        return "NULL"
    abs_v = abs(val)
    sign = "-" if val < 0 else ""
    if abs_v >= 1e9:
        return f"{sign}${abs_v / 1e9:.2f}B"
    if abs_v >= 1e6:
        return f"{sign}${abs_v / 1e6:.2f}M"
    if abs_v >= 1e3:
        return f"{sign}${abs_v / 1e3:.1f}K"
    return f"{sign}${abs_v:.2f}"


def _unknown_symbol_output(tool_name: str, raw_symbol: str | None, snapshot: HarnessSnapshot) -> ToolOutput:
    sample = ", ".join(sorted(snapshot.symbols)[:8])
    shown = raw_symbol or "(empty)"
    return ToolOutput(
        tool_name=tool_name,
        status="rejected",
        title=f"Mã tài sản không hợp lệ: {shown}",
        metrics={"requested_symbol": shown, "universe_size": len(snapshot.symbols)},
        warnings=["UNKNOWN_SYMBOL"],
        sources=["serving.screener_score"],
        summary_vi=(
            f"Mã '{shown}' không có trong danh mục {len(snapshot.symbols)} tài sản đang hoạt động của QuantVision "
            f"(ví dụ: {sample}). Không tạo số liệu giả định."
        ),
        summary_en=(
            f"Symbol '{shown}' is not in the active {len(snapshot.symbols)}-asset QuantVision universe "
            f"(e.g., {sample}). Refusing to fabricate metrics."
        ),
    )


def _scope_degraded_symbols(snapshot: HarnessSnapshot, scope: str) -> list[str]:
    entry = snapshot.lineage.get(scope, {})
    cov = entry.get("coverage") if isinstance(entry, dict) else None
    if isinstance(cov, dict) and isinstance(cov.get("degraded_symbols"), list):
        return [str(s).upper() for s in cov["degraded_symbols"]]
    return []


def explain_screener_score(snapshot: HarnessSnapshot, symbol: str) -> ToolOutput:
    """Tool 1: 6-factor Screener score & PARTIAL/RANKED root-cause attribution."""
    sym = sanitize_symbol(symbol)
    if not sym or sym not in snapshot.symbols:
        return _unknown_symbol_output("explain_screener_score", symbol, snapshot)

    asset = next((a for a in snapshot.payload.get("assets", []) if str(a.get("symbol", "")).upper() == sym), None)
    if asset is None:
        return _unknown_symbol_output("explain_screener_score", symbol, snapshot)

    detail = snapshot.screener_details.get(sym)
    has_factor_ranks = detail is not None and any(k in detail for k, _, _, _ in SCREENER_FACTORS)
    defi_rows = [r for r in snapshot.payload.get("defi", []) if str(r.get("symbol", "")).upper() == sym]
    latest_defi = defi_rows[0] if defi_rows else None

    as_of_dt = str(asset.get("day") or snapshot.payload.get("release") or "")
    status = str(asset.get("status") or "UNKNOWN")
    factors_avail = int(asset.get("factors") or 0)
    score = asset.get("score")
    freshness = str(asset.get("freshness") or "MISSING")
    snap_dt = asset.get("snapshot")
    sector = str(asset.get("sector") or "")
    position = asset.get("position")

    warnings: list[str] = []
    if snapshot.source == "preview":
        warnings.append("PREVIEW_SOURCE")
    if status == "PARTIAL":
        warnings.append("PARTIAL_FACTORS")
    elif status == "NOT_RANKABLE":
        warnings.append("NOT_RANKABLE")
    if freshness == "STALE":
        warnings.append("STALE_FUNDAMENTAL")

    daily_degraded = _scope_degraded_symbols(snapshot, "daily")
    if sym in daily_degraded:
        warnings.append(f"DEGRADED_SYMBOL:{sym}")

    factor_rows: list[dict[str, Any]] = []
    missing_factors: list[str] = []
    available_weight_sum = 0

    if has_factor_ranks and detail is not None:
        for col, label, weight, group in SCREENER_FACTORS:
            val = detail.get(col)
            is_avail = val is not None
            if is_avail:
                available_weight_sum += weight
                reason = "available"
            else:
                missing_factors.append(label)
                if group == "defi":
                    if freshness == "NOT_APPLICABLE":
                        reason = "non_defi_or_unmapped"
                    elif freshness == "STALE":
                        reason = "stale_fundamental_snapshot"
                    elif freshness == "MISSING":
                        reason = "missing_fundamental_snapshot"
                    else:
                        reason = "null_defi_metric_or_zero_tvl"
                else:
                    reason = "insufficient_market_window"
            factor_rows.append({
                "factor": label,
                "column": col,
                "group": group,
                "weight_pct": weight,
                "percentile": round(float(val), 4) if is_avail else None,
                "status": "AVAILABLE" if is_avail else "MISSING",
                "reason": reason,
            })
        counted = sum(1 for r in factor_rows if r["status"] == "AVAILABLE")
        if counted != factors_avail:
            warnings.append("FACTOR_COUNT_MISMATCH")
    else:
        # Preview / summary projection: verify market vs DeFi coverage from asset + defi snapshot.
        market_checks = [
            ("Momentum (30D Return)", "ret_30d", 20, asset.get("ret_30d") is not None),
            ("Taker Flow (7D Avg Buy Share)", "avg_taker_buy_7d", 20, True),
            ("Liquidity (30D Avg Quote Vol)", "quote_vol_30d_avg", 15, True),
            ("Low Volatility (30D Ann Vol)", "vol_30d_ann", 15, asset.get("vol_30d_ann") is not None),
        ]
        defi_ok = freshness == "FRESH" and factors_avail >= 6
        fees_ok = defi_ok or (
            freshness == "FRESH" and latest_defi is not None and latest_defi.get("fees") is not None and factors_avail >= 5
        )
        fee_tvl_ok = defi_ok or (
            freshness == "FRESH"
            and latest_defi is not None
            and latest_defi.get("fees") is not None
            and latest_defi.get("tvl") not in (None, 0)
            and factors_avail == 6
        )
        defi_reason = (
            "non_defi_or_unmapped"
            if freshness == "NOT_APPLICABLE"
            else "stale_fundamental_snapshot"
            if freshness == "STALE"
            else "missing_or_null_defi_metric"
        )
        for label, col, weight, ok in market_checks:
            if ok:
                available_weight_sum += weight
            else:
                missing_factors.append(label)
            factor_rows.append({
                "factor": label,
                "column": col,
                "group": "market",
                "weight_pct": weight,
                "percentile": None,
                "status": "AVAILABLE" if ok else "MISSING",
                "reason": "available_summary_only" if ok else "missing_market_input",
            })
        for label, col, ok in (
            ("Protocol Fees (30D USD)", "fees_30d_usd", fees_ok),
            ("Annualized Fees / TVL", "fee_tvl_ann", fee_tvl_ok),
        ):
            if ok:
                available_weight_sum += 15
            else:
                missing_factors.append(label)
            factor_rows.append({
                "factor": label,
                "column": col,
                "group": "defi",
                "weight_pct": 15,
                "percentile": None,
                "status": "AVAILABLE" if ok else "MISSING",
                "reason": "available_summary_only" if ok else defi_reason,
            })

    score_str = f"{float(score) * 100:.1f}/100" if score is not None else "NULL"
    rank_str = f"#{int(position)} ({status})" if position is not None else "N/A"
    if status == "RANKED":
        reason_vi = "Đủ cả 6/6 nhân tố (4 thị trường + 2 DeFi), tham gia nhóm xếp hạng chính RANKED."
        reason_en = "All 6/6 factors are available (4 market + 2 DeFi); ranked in the primary RANKED cohort."
    elif status == "PARTIAL":
        miss_txt = ", ".join(missing_factors) if missing_factors else "nhân tố DeFi"
        if freshness == "NOT_APPLICABLE":
            cause_vi = "mã không thuộc nhóm giao thức DeFi được ánh xạ (NOT_APPLICABLE)"
            cause_en = "asset is not mapped to a DeFi protocol adapter (NOT_APPLICABLE)"
        elif freshness == "STALE":
            cause_vi = f"snapshot DeFi gần nhất ({snap_dt}) đã cũ hơn ngưỡng 1 ngày (STALE)"
            cause_en = f"latest DeFi snapshot ({snap_dt}) exceeds the 1-day freshness limit (STALE)"
        elif freshness == "MISSING":
            cause_vi = "chưa có snapshot DeFi hợp lệ không vượt quá ngày chốt điểm (MISSING)"
            cause_en = "no valid DeFi snapshot on or before as_of_dt (MISSING)"
        else:
            cause_vi = "thiếu chỉ số phí/TVL hợp lệ hoặc TVL bằng 0 tại ngày chốt điểm"
            cause_en = "missing valid 30D fees/TVL or zero TVL at scoring cutoff"
        reason_vi = (
            f"Chỉ có {factors_avail}/6 nhân tố (thiếu: {miss_txt}) do {cause_vi}. "
            f"Điểm chỉ chuẩn hóa trên các nhân tố sẵn có (không điền 0) và xếp hạng riêng trong nhóm PARTIAL."
        )
        reason_en = (
            f"Only {factors_avail}/6 factors are available (missing: {miss_txt}) because {cause_en}. "
            f"Score re-normalizes over available weights (never zero-filled) and ranks separately in PARTIAL."
        )
    else:
        reason_vi = f"Chỉ có {factors_avail}/6 nhân tố, dưới mức tối thiểu 3 nhân tố thị trường nên không xếp hạng (NOT_RANKABLE)."
        reason_en = f"Only {factors_avail}/6 factors available, below the minimum 3 market factors (NOT_RANKABLE)."

    summary_vi = (
        f"{sym} ({sector}) tại mốc {as_of_dt} UTC đạt điểm {score_str}, hạng nội ngành {rank_str}, "
        f"độ mới DeFi={freshness} (snapshot: {snap_dt or 'không có'}). {reason_vi}"
    )
    summary_en = (
        f"{sym} ({sector}) as of {as_of_dt} UTC scores {score_str}, sector rank {rank_str}, "
        f"DeFi freshness={freshness} (snapshot: {snap_dt or 'none'}). {reason_en}"
    )

    return ToolOutput(
        tool_name="explain_screener_score",
        status="partial" if status != "RANKED" else "ok",
        title=f"Screener Attribution · {sym} ({as_of_dt} UTC)",
        metrics={
            "symbol": sym,
            "sector": sector,
            "as_of_dt": as_of_dt,
            "ranking_status": status,
            "sector_rank": position,
            "composite_score_weighted": score,
            "factors_available": factors_avail,
            "available_weight_sum": available_weight_sum,
            "fundamental_freshness": freshness,
            "fundamental_snapshot_dt": snap_dt,
            "ret_7d": asset.get("ret_7d"),
            "ret_30d": asset.get("ret_30d"),
            "vol_30d_ann": asset.get("vol_30d_ann"),
            "beta_vs_btc_30d": asset.get("beta"),
            "detail_level": "full_percentiles" if has_factor_ranks else "summary_projection",
        },
        rows=factor_rows,
        warnings=warnings,
        sources=["serving.screener_score", "serving.serving_releases", "serving.release_health"],
        summary_vi=summary_vi,
        summary_en=summary_en,
    )


def _compute_orderflow_stats(snapshot: HarnessSnapshot, sym: str, hours: int) -> dict[str, Any]:
    bars = sorted(
        (b for b in snapshot.payload.get("bars", []) if str(b.get("symbol", "")).upper() == sym),
        key=lambda r: str(r.get("day", "")),
    )
    latest_bar = bars[-1] if bars else {}
    asset = next((a for a in snapshot.payload.get("assets", []) if str(a.get("symbol", "")).upper() == sym), {})
    baseline = next((b for b in snapshot.payload.get("baseline", []) if str(b.get("symbol", "")).upper() == sym), {})

    sym_flows = sorted(
        (f for f in snapshot.payload.get("flow", []) if str(f.get("symbol", "")).upper() == sym),
        key=lambda r: str(r.get("bar_ts", "")),
    )
    window_flows = sym_flows[-hours:] if sym_flows else []
    observed = [f for f in window_flows if not f.get("is_missing")]
    missing_hours = sum(1 for f in window_flows if f.get("is_missing"))

    total_vol = sum(float(f["volume"]) for f in observed if f.get("volume") is not None)
    total_sell = sum(float(f["sell"]) for f in observed if f.get("sell") is not None)
    total_net = sum(float(f["net"]) for f in observed if f.get("net") is not None)
    total_buy = max(0.0, total_vol - total_sell) if total_vol > 0 else 0.0
    buy_share = (total_buy / total_vol) if total_vol > 0 else None

    sessions: dict[str, dict[str, float | int]] = {}
    for f in observed:
        sess = str(f.get("session_name") or "Unknown")
        bucket = sessions.setdefault(sess, {"hours": 0, "volume_usd": 0.0, "net_flow_usd": 0.0})
        bucket["hours"] = int(bucket["hours"]) + 1
        bucket["volume_usd"] = round(float(bucket["volume_usd"]) + float(f.get("volume") or 0.0), 2)
        bucket["net_flow_usd"] = round(float(bucket["net_flow_usd"]) + float(f.get("net") or 0.0), 2)

    okx_close = latest_bar.get("okx")
    close = latest_bar.get("close")
    okx_spread = None
    if okx_close is not None and close not in (None, 0):
        okx_spread = round(abs(float(okx_close) - float(close)) / float(close), 6)

    return {
        "symbol": sym,
        "daily_as_of": latest_bar.get("day") or asset.get("day"),
        "close_usdt": close,
        "change_1d": latest_bar.get("change_1d"),
        "ret_7d": asset.get("ret_7d"),
        "ret_30d": asset.get("ret_30d"),
        "okx_close_usdt": okx_close,
        "okx_spread_pct": okx_spread,
        "window_hours_requested": hours,
        "observed_hours": len(observed),
        "missing_hours": missing_hours,
        "first_bar_ts": window_flows[0].get("bar_ts") if window_flows else None,
        "last_bar_ts": window_flows[-1].get("bar_ts") if window_flows else None,
        "total_volume_usd": round(total_vol, 2),
        "total_net_flow_usd": round(total_net, 2),
        "weighted_taker_buy_ratio": round(buy_share, 4) if buy_share is not None else None,
        "baseline_7d_buy_share": baseline.get("buy"),
        "baseline_7d_status": baseline.get("status"),
        "sessions": sessions,
    }


def get_market_orderflow(
    snapshot: HarnessSnapshot,
    symbol: str,
    hours: int = 24,
    compare_symbol: str | None = None,
) -> ToolOutput:
    """Tool 2: Daily price + closed 1H spot orderflow (with DEGRADED symbol awareness)."""
    sym = sanitize_symbol(symbol)
    if not sym or sym not in snapshot.symbols:
        return _unknown_symbol_output("get_market_orderflow", symbol, snapshot)

    clamped_hours = max(1, min(168, int(hours)))
    cmp_sym = sanitize_symbol(compare_symbol) if compare_symbol else None
    if compare_symbol and (not cmp_sym or cmp_sym not in snapshot.symbols):
        return _unknown_symbol_output("get_market_orderflow", compare_symbol, snapshot)

    warnings: list[str] = []
    if snapshot.source == "preview":
        warnings.append("PREVIEW_SOURCE")

    hourly_health = snapshot.lineage.get("hourly", {}).get("publish_health")
    hourly_degraded = _scope_degraded_symbols(snapshot, "hourly")
    if hourly_health == "DEGRADED":
        warnings.append("DEGRADED_SCOPE:hourly")

    primary = _compute_orderflow_stats(snapshot, sym, clamped_hours)
    if sym in hourly_degraded:
        warnings.append(f"DEGRADED_SYMBOL:{sym}")
    if primary["missing_hours"] > 0:
        warnings.append(f"MISSING_HOURLY_BARS:{sym}:{primary['missing_hours']}")

    rows = [
        {
            "symbol": primary["symbol"],
            "close_usdt": primary["close_usdt"],
            "ret_7d": primary["ret_7d"],
            "observed_hours": primary["observed_hours"],
            "missing_hours": primary["missing_hours"],
            "total_volume_usd": primary["total_volume_usd"],
            "total_net_flow_usd": primary["total_net_flow_usd"],
            "weighted_taker_buy_ratio": primary["weighted_taker_buy_ratio"],
        }
    ]
    metrics: dict[str, Any] = {"primary": primary}

    cmp_note_vi = ""
    cmp_note_en = ""
    if cmp_sym and cmp_sym != sym:
        secondary = _compute_orderflow_stats(snapshot, cmp_sym, clamped_hours)
        if cmp_sym in hourly_degraded:
            warnings.append(f"DEGRADED_SYMBOL:{cmp_sym}")
        if secondary["missing_hours"] > 0:
            warnings.append(f"MISSING_HOURLY_BARS:{cmp_sym}:{secondary['missing_hours']}")
        metrics["comparison"] = secondary
        rows.append({
            "symbol": secondary["symbol"],
            "close_usdt": secondary["close_usdt"],
            "ret_7d": secondary["ret_7d"],
            "observed_hours": secondary["observed_hours"],
            "missing_hours": secondary["missing_hours"],
            "total_volume_usd": secondary["total_volume_usd"],
            "total_net_flow_usd": secondary["total_net_flow_usd"],
            "weighted_taker_buy_ratio": secondary["weighted_taker_buy_ratio"],
        })
        cmp_note_vi = (
            f" So với {cmp_sym}: lợi suất 7N {_fmt_pct(secondary['ret_7d'])}, "
            f"dòng tiền ròng {clamped_hours}h {_fmt_usd(secondary['total_net_flow_usd'])} "
            f"(mua chủ động {_fmt_pct(secondary['weighted_taker_buy_ratio'])})."
        )
        cmp_note_en = (
            f" Compared with {cmp_sym}: 7D return {_fmt_pct(secondary['ret_7d'])}, "
            f"{clamped_hours}h net flow {_fmt_usd(secondary['total_net_flow_usd'])} "
            f"(taker buy {_fmt_pct(secondary['weighted_taker_buy_ratio'])})."
        )

    degraded_note_vi = (
        f" Cảnh báo: {sym} đang nằm trong danh sách DEGRADED của release Hourly mới nhất."
        if sym in hourly_degraded
        else ""
    )
    degraded_note_en = (
        f" Warning: {sym} is flagged in DEGRADED symbols on the active Hourly release."
        if sym in hourly_degraded
        else ""
    )

    summary_vi = (
        f"{sym} đóng cửa ngày {primary['daily_as_of']} ở {primary['close_usdt']} USDT "
        f"(7N: {_fmt_pct(primary['ret_7d'])}, 30N: {_fmt_pct(primary['ret_30d'])}). "
        f"Trong {primary['observed_hours']}/{clamped_hours} giờ đóng (thiếu {primary['missing_hours']} giờ), "
        f"tổng giao dịch {_fmt_usd(primary['total_volume_usd'])}, dòng tiền ròng {_fmt_usd(primary['total_net_flow_usd'])}, "
        f"tỷ trọng mua chủ động {_fmt_pct(primary['weighted_taker_buy_ratio'])}.{cmp_note_vi}{degraded_note_vi}"
    )
    summary_en = (
        f"{sym} closed {primary['daily_as_of']} at {primary['close_usdt']} USDT "
        f"(7D: {_fmt_pct(primary['ret_7d'])}, 30D: {_fmt_pct(primary['ret_30d'])}). "
        f"Over {primary['observed_hours']}/{clamped_hours} closed hours ({primary['missing_hours']} missing), "
        f"quote volume was {_fmt_usd(primary['total_volume_usd'])}, net taker flow {_fmt_usd(primary['total_net_flow_usd'])}, "
        f"weighted taker buy ratio {_fmt_pct(primary['weighted_taker_buy_ratio'])}.{cmp_note_en}{degraded_note_en}"
    )

    return ToolOutput(
        tool_name="get_market_orderflow",
        status="partial" if (primary["missing_hours"] > 0 or sym in hourly_degraded) else "ok",
        title=f"Market & {clamped_hours}H Orderflow · {sym}" + (f" vs {cmp_sym}" if cmp_sym and cmp_sym != sym else ""),
        metrics=metrics,
        rows=rows,
        warnings=warnings,
        sources=[
            "serving.fact_price_daily",
            "serving.feature_orderflow_1h",
            "serving.asset_baseline_7d",
            "serving.release_health",
        ],
        summary_vi=summary_vi,
        summary_en=summary_en,
    )


def get_defi_and_options(
    snapshot: HarnessSnapshot,
    symbol: str,
    *,
    now_utc: datetime | None = None,
) -> ToolOutput:
    """Tool 3: Separate live DeFi snapshots from 90D reconstructed history + Deribit BTC/ETH options."""
    sym = sanitize_symbol(symbol)
    if not sym or sym not in snapshot.symbols:
        return _unknown_symbol_output("get_defi_and_options", symbol, snapshot)

    warnings: list[str] = []
    if snapshot.source == "preview":
        warnings.append("PREVIEW_SOURCE")

    live_rows = sorted(
        (r for r in snapshot.payload.get("defi", []) if str(r.get("symbol", "")).upper() == sym),
        key=lambda r: str(r.get("day", "")),
        reverse=True,
    )
    latest_live = live_rows[0] if live_rows else None

    hist_rows = sorted(
        (r for r in snapshot.payload.get("defi_history", []) if str(r.get("symbol", "")).upper() == sym),
        key=lambda r: str(r.get("day", "")),
    )
    hist_days_with_tvl = sum(1 for r in hist_rows if r.get("tvl") is not None)
    hist_days_with_fees = sum(1 for r in hist_rows if r.get("fees") is not None)
    latest_hist = hist_rows[-1] if hist_rows else None

    options_summary: dict[str, Any] | None = None
    if sym in ("BTC", "ETH"):
        opt_rows = [o for o in snapshot.payload.get("options", []) if str(o.get("currency", "")).upper() == sym]
        if opt_rows:
            expiries = sorted({str(o["expiry"]) for o in opt_rows if o.get("expiry")})
            call_oi = sum(float(o["oi"]) for o in opt_rows if o.get("side") == "C" and o.get("oi") is not None)
            put_oi = sum(float(o["oi"]) for o in opt_rows if o.get("side") == "P" and o.get("oi") is not None)
            underlying = next((float(o["underlying"]) for o in opt_rows if o.get("underlying") is not None), None)
            slot_str = snapshot.lineage.get("deribit", {}).get("slot") or opt_rows[0].get("as_of")
            nearest_expiry = expiries[0] if expiries else None
            atm_iv = None
            atm_strike = None
            if nearest_expiry and underlying is not None:
                near = [o for o in opt_rows if str(o.get("expiry")) == nearest_expiry and o.get("strike") is not None]
                if near:
                    atm_strike = min((float(o["strike"]) for o in near), key=lambda k: abs(k - underlying))
                    ivs = [float(o["iv"]) for o in near if float(o["strike"]) == atm_strike and o.get("iv") is not None]
                    if ivs:
                        atm_iv = round(sum(ivs) / len(ivs), 2)

            ref_now = now_utc or datetime.now(UTC)
            slot_dt = _parse_iso_utc(slot_str)
            slot_age_h = round((ref_now - slot_dt).total_seconds() / 3600.0, 2) if slot_dt else None
            if slot_age_h is not None and slot_age_h > 2.0 and snapshot.source == "serving":
                warnings.append("STALE_DERIBIT_OPTIONS")

            options_summary = {
                "currency": sym,
                "contracts": len(opt_rows),
                "expiries": len(expiries),
                "nearest_expiry": nearest_expiry,
                "underlying_usd": underlying,
                "call_oi": round(call_oi, 2),
                "put_oi": round(put_oi, 2),
                "put_call_oi_ratio": round(put_oi / call_oi, 4) if call_oi > 0 else None,
                "nearest_atm_strike": atm_strike,
                "nearest_atm_iv_pct": atm_iv,
                "snapshot_slot": slot_str,
                "slot_age_hours": slot_age_h,
            }

    live_summary = (
        {
            "source_type": "live_captured_snapshot",
            "snapshot_dt": latest_live.get("day"),
            "tvl_usd": latest_live.get("tvl"),
            "fees_30d_usd": latest_live.get("fees"),
            "revenue_30d_usd": latest_live.get("revenue"),
            "tvl_status": latest_live.get("tvl_status"),
            "fees_30d_status": latest_live.get("fees_30d_status"),
            "revenue_30d_status": latest_live.get("revenue_30d_status"),
        }
        if latest_live
        else {"source_type": "live_captured_snapshot", "available": False}
    )
    hist_summary = {
        "source_type": "reconstructed_retrospective_history",
        "days_total": len(hist_rows),
        "days_with_tvl": hist_days_with_tvl,
        "days_with_fees": hist_days_with_fees,
        "latest_metric_date": latest_hist.get("day") if latest_hist else None,
        "latest_tvl_usd": latest_hist.get("tvl") if latest_hist else None,
        "latest_fees_1d_usd": latest_hist.get("fees") if latest_hist else None,
    }

    rows: list[dict[str, Any]] = [
        {
            "series": "DeFi Live Snapshot",
            "date": live_summary.get("snapshot_dt"),
            "tvl_usd": live_summary.get("tvl_usd"),
            "fees_30d_usd": live_summary.get("fees_30d_usd"),
            "revenue_30d_usd": live_summary.get("revenue_30d_usd"),
            "status": f"tvl={live_summary.get('tvl_status')}, fees={live_summary.get('fees_30d_status')}",
        },
        {
            "series": "DeFi 90D Reconstructed History",
            "date": hist_summary["latest_metric_date"],
            "tvl_usd": hist_summary["latest_tvl_usd"],
            "fees_30d_usd": latest_hist.get("fees_30d") if latest_hist else None,
            "revenue_30d_usd": latest_hist.get("revenue_30d") if latest_hist else None,
            "status": f"{hist_days_with_tvl}/{len(hist_rows)}d TVL, {hist_days_with_fees}/{len(hist_rows)}d fees",
        },
    ]

    if latest_live and latest_live.get("tvl_status") == "not_applicable":
        defi_vi = f"{sym} không áp dụng chỉ số DeFi (tvl_status=not_applicable, giá trị giữ nguyên NULL)."
        defi_en = f"{sym} has non-applicable DeFi metrics (tvl_status=not_applicable, preserved as NULL)."
    elif latest_live:
        defi_vi = (
            f"Snapshot DeFi thực thu ngày {latest_live.get('day')}: TVL {_fmt_usd(latest_live.get('tvl'))} "
            f"({latest_live.get('tvl_status')}), phí 30N {_fmt_usd(latest_live.get('fees'))} "
            f"({latest_live.get('fees_30d_status')}), doanh thu 30N {_fmt_usd(latest_live.get('revenue'))}. "
            f"Chuỗi lịch sử hồi cứu 90N tách riêng có {hist_days_with_tvl}/{len(hist_rows)} ngày có TVL."
        )
        defi_en = (
            f"Live DeFi snapshot on {latest_live.get('day')}: TVL {_fmt_usd(latest_live.get('tvl'))} "
            f"({latest_live.get('tvl_status')}), 30D fees {_fmt_usd(latest_live.get('fees'))} "
            f"({latest_live.get('fees_30d_status')}), 30D revenue {_fmt_usd(latest_live.get('revenue'))}. "
            f"Separate 90D reconstructed history covers {hist_days_with_tvl}/{len(hist_rows)} TVL days."
        )
    else:
        defi_vi = f"Chưa có snapshot DeFi thực thu cho {sym}."
        defi_en = f"No live DeFi snapshot available for {sym}."

    opt_vi = ""
    opt_en = ""
    if options_summary:
        opt_vi = (
            f" Quyền chọn Deribit {sym} (slot {options_summary['snapshot_slot']}): "
            f"{options_summary['contracts']} hợp đồng / {options_summary['expiries']} kỳ hạn, "
            f"Call OI {options_summary['call_oi']}, Put OI {options_summary['put_oi']} "
            f"(P/C={options_summary['put_call_oi_ratio']}), ATM IV kỳ gần nhất ({options_summary['nearest_expiry']}) "
            f"= {options_summary['nearest_atm_iv_pct']}%."
        )
        opt_en = (
            f" Deribit {sym} options (slot {options_summary['snapshot_slot']}): "
            f"{options_summary['contracts']} contracts / {options_summary['expiries']} expiries, "
            f"Call OI {options_summary['call_oi']}, Put OI {options_summary['put_oi']} "
            f"(P/C={options_summary['put_call_oi_ratio']}), nearest expiry ({options_summary['nearest_expiry']}) "
            f"ATM IV = {options_summary['nearest_atm_iv_pct']}%."
        )

    return ToolOutput(
        tool_name="get_defi_and_options",
        status="ok",
        title=f"DeFi & Options · {sym}",
        metrics={
            "symbol": sym,
            "live_snapshot": live_summary,
            "reconstructed_history": hist_summary,
            "deribit_options": options_summary,
        },
        rows=rows,
        warnings=warnings,
        sources=["serving.fact_protocol_fundamental", "serving.fact_defillama_history", "serving.option_chain"],
        summary_vi=defi_vi + opt_vi,
        summary_en=defi_en + opt_en,
    )


def get_data_quality(
    snapshot: HarnessSnapshot,
    symbol: str | None = None,
    *,
    now_utc: datetime | None = None,
) -> ToolOutput:
    """Tool 4: Live UTC freshness vs SLA, release_health (HEALTHY/DEGRADED), ops & OKX spreads."""
    sym = sanitize_symbol(symbol) if symbol else None
    if symbol and (not sym or sym not in snapshot.symbols):
        return _unknown_symbol_output("get_data_quality", symbol, snapshot)

    ref_now = now_utc or datetime.now(UTC)
    warnings: list[str] = []
    if snapshot.source == "preview":
        warnings.append("PREVIEW_SOURCE")

    scope_rows: list[dict[str, Any]] = []
    stale_scopes: list[str] = []
    degraded_scopes: list[str] = []

    for scope in ("hourly", "daily", "history", "ops"):
        cutoff_str = snapshot.cutoffs.get(scope)
        lin = snapshot.lineage.get(scope, {})
        sla_h = SCOPE_SLA_HOURS[scope]
        age_h = None
        is_stale = False
        if cutoff_str:
            cutoff_dt = _parse_iso_utc(cutoff_str)
            if cutoff_dt is not None:
                age_h = round((ref_now - cutoff_dt).total_seconds() / 3600.0, 2)
                if age_h > sla_h:
                    is_stale = True
                    stale_scopes.append(scope)
                    warnings.append(f"STALE_SCOPE:{scope}")

        pub_health = lin.get("publish_health", "UNKNOWN")
        cov = lin.get("coverage") if isinstance(lin.get("coverage"), dict) else {}
        cov_pct = cov.get("coverage_pct")
        deg_syms = cov.get("degraded_symbols") or []
        if pub_health == "DEGRADED":
            degraded_scopes.append(scope)
            warnings.append(f"DEGRADED_SCOPE:{scope}")
            if sym and sym in [str(s).upper() for s in deg_syms]:
                warnings.append(f"DEGRADED_SYMBOL:{sym}")

        if cutoff_str or lin:
            scope_rows.append({
                "scope": scope,
                "release_id": lin.get("release_id"),
                "as_of_utc": cutoff_str,
                "age_hours": age_h,
                "sla_hours": sla_h,
                "stale_by_clock": is_stale,
                "publish_health": pub_health,
                "coverage_pct": cov_pct,
                "degraded_symbols": deg_syms,
            })

    ops_rows = snapshot.payload.get("ops", [])
    if sym:
        ops_rows = [r for r in ops_rows if str(r.get("symbol", "")).upper() == sym]
    ops_counts: dict[str, int] = {}
    for row in ops_rows:
        st = str(row.get("run_status") or "UNKNOWN")
        ops_counts[st] = ops_counts.get(st, 0) + 1

    exceptions = snapshot.payload.get("exceptions", [])
    if sym:
        exceptions = [e for e in exceptions if str(e.get("symbol", "")).upper() == sym]
    quality_row = (snapshot.payload.get("quality") or [{}])[0]

    scope_note_vi = (
        f"Có {len(stale_scopes)} scope quá hạn SLA theo đồng hồ UTC ({', '.join(stale_scopes)})."
        if stale_scopes
        else "Tất cả scope có cutoff đều trong hạn SLA theo đồng hồ UTC."
    )
    scope_note_en = (
        f"{len(stale_scopes)} scope(s) exceed UTC SLA limits ({', '.join(stale_scopes)})."
        if stale_scopes
        else "All scopes with cutoffs are within UTC SLA limits."
    )
    deg_note_vi = (
        f" Cảnh báo DEGRADED ở scope: {', '.join(degraded_scopes)}."
        if degraded_scopes
        else " Mọi release đang ở trạng thái HEALTHY."
        if scope_rows
        else ""
    )
    deg_note_en = (
        f" DEGRADED publish detected in: {', '.join(degraded_scopes)}."
        if degraded_scopes
        else " All active releases are HEALTHY."
        if scope_rows
        else ""
    )

    target_label = f"cho {sym}" if sym else "toàn hệ thống"
    target_label_en = f"for {sym}" if sym else "system-wide"
    summary_vi = (
        f"Kiểm tra chất lượng dữ liệu {target_label} tại {ref_now.strftime('%Y-%m-%d %H:%M UTC')} "
        f"(nguồn {snapshot.source}): {scope_note_vi}{deg_note_vi} "
        f"Ops freshness: {ops_counts or 'không có trong preview'}. "
        f"Chênh giá Binance/OKX >1%: {len(exceptions)} ca (tổng lịch sử: {quality_row.get('anomalies', len(exceptions))})."
    )
    summary_en = (
        f"Data quality check {target_label_en} at {ref_now.strftime('%Y-%m-%d %H:%M UTC')} "
        f"(source={snapshot.source}): {scope_note_en}{deg_note_en} "
        f"Ops freshness counts: {ops_counts or 'unavailable in preview'}. "
        f"Binance/OKX spreads >1%: {len(exceptions)} shown (total anomalies: {quality_row.get('anomalies', len(exceptions))})."
    )

    return ToolOutput(
        tool_name="get_data_quality",
        status="partial" if (stale_scopes or degraded_scopes) else "ok",
        title="Data Quality & Release Health" + (f" · {sym}" if sym else ""),
        metrics={
            "checked_at_utc": ref_now.isoformat(),
            "source": snapshot.source,
            "symbol_filter": sym,
            "stale_scopes": stale_scopes,
            "degraded_scopes": degraded_scopes,
            "ops_status_counts": ops_counts,
            "okx_anomalies_shown": len(exceptions),
            "daily_last_day": quality_row.get("last_day"),
        },
        rows=scope_rows or exceptions[:5],
        warnings=warnings,
        sources=["serving.serving_releases", "serving.release_health", "serving.pipeline_health", "serving.fact_price_daily"],
        summary_vi=summary_vi,
        summary_en=summary_en,
    )


def get_metric_definition(snapshot: HarnessSnapshot, query: str) -> ToolOutput:
    """Tool 5: Zero-latency in-memory lookup over scripts/lineage.py static catalog + business rules."""
    raw = canonicalize_text(query).lower()
    tokens = [tok for tok in raw.replace("/", " ").replace("-", " ").split() if len(tok) >= 2]
    catalog = load_catalog()
    views = catalog.get("views", {})

    matched_rules: list[dict[str, Any]] = []
    rule_keywords = {
        "screener_score": ("screener", "factor", "nhân tố", "partial", "ranked", "điểm", "trọng số", "weight"),
        "null_vs_zero": ("null", "zero", "thiếu", "bằng 0", "not_applicable"),
        "defi_snapshot_vs_history": ("defi", "snapshot", "history", "hồi cứu", "reconstructed", "defillama"),
        "vol_5m_estimate": ("5m", "std_vol_5m_usd", "avg_vol_5m_usd", "5 phút", "baseline"),
        "degraded_publish": ("degraded", "healthy", "failed", "coverage", "90%", "wap", "gap"),
    }
    for key, kws in rule_keywords.items():
        if not raw or any(kw in raw for kw in kws):
            rule = BUSINESS_RULES[key]
            matched_rules.append({"rule": key, "title": rule["title"], "vi": rule["summary_vi"], "en": rule["summary_en"]})

    matched_views: list[dict[str, Any]] = []
    matched_cols: list[dict[str, Any]] = []
    for view_name, spec in views.items():
        v_low = view_name.lower()
        if any(tok in v_low for tok in tokens):
            matched_views.append({
                "view": f"serving.{view_name}",
                "scope": spec.get("scope"),
                "grain": spec.get("grain"),
                "sla_hours": spec.get("sla_hours"),
                "keys": spec.get("keys"),
                "downstream_impact": spec.get("downstream_impact"),
            })
        for col in spec.get("columns", []):
            c_name = str(col.get("name", "")).lower()
            c_gloss = str(col.get("glossary", "")).lower()
            if tokens and any(tok in c_name or tok in c_gloss for tok in tokens):
                matched_cols.append({
                    "view": f"serving.{view_name}",
                    "column": col["name"],
                    "unit": col["unit"],
                    "glossary": col["glossary"],
                    "source": col["source"],
                })

    if not matched_rules and not matched_views and not matched_cols:
        # Default overview of core business rules so user gets helpful grounded documentation.
        matched_rules = [
            {"rule": k, "title": v["title"], "vi": v["summary_vi"], "en": v["summary_en"]}
            for k, v in BUSINESS_RULES.items()
        ]

    rows = (matched_cols[:8] or matched_views[:6]) if (matched_cols or matched_views) else [
        {"rule": r["rule"], "title": r["title"], "detail": r["vi"]} for r in matched_rules[:5]
    ]
    summary_vi = " ".join(r["vi"] for r in matched_rules[:2]) if matched_rules else ""
    if matched_cols:
        top = matched_cols[0]
        summary_vi = (
            f"Cột `{top['column']}` ({top['view']}) có đơn vị `{top['unit']}`, nguồn `{top['source']}`: "
            f"{top['glossary']}. " + summary_vi
        ).strip()
    elif matched_views and not summary_vi:
        v = matched_views[0]
        summary_vi = f"View `{v['view']}` (scope {v['scope']}, SLA {v['sla_hours']}h) có grain: {v['grain']}."

    summary_en = " ".join(r["en"] for r in matched_rules[:2]) if matched_rules else ""
    if matched_cols:
        top = matched_cols[0]
        summary_en = (
            f"Column `{top['column']}` ({top['view']}) has unit `{top['unit']}`, source `{top['source']}`: "
            f"{top['glossary']}. " + summary_en
        ).strip()
    elif matched_views and not summary_en:
        v = matched_views[0]
        summary_en = f"View `{v['view']}` (scope={v['scope']}, SLA={v['sla_hours']}h) has grain: {v['grain']}."

    return ToolOutput(
        tool_name="get_metric_definition",
        status="ok",
        title=f"Catalog & Metric Definition · {query or 'Overview'}",
        metrics={
            "query": query,
            "catalog_views_total": len(views),
            "matched_views": len(matched_views),
            "matched_columns": len(matched_cols),
            "matched_rules": [r["rule"] for r in matched_rules],
        },
        rows=rows,
        warnings=[],
        sources=["catalog:scripts/lineage.py", "dbt/models/gold/screener_score.sql"],
        summary_vi=summary_vi,
        summary_en=summary_en,
    )


def get_sector_and_ranking(
    snapshot: HarnessSnapshot,
    sector: str | None = None,
    ranking_status: str = "ALL",
    top_n: int = 5,
) -> ToolOutput:
    """Tool 6: Sector performance, 30D correlations, and RANKED/PARTIAL-separated leaderboards."""
    limit = max(1, min(15, int(top_n)))
    status_filter = canonicalize_text(ranking_status or "ALL").upper()
    if status_filter not in ("ALL", "RANKED", "PARTIAL"):
        status_filter = "ALL"

    sectors_raw = list(snapshot.payload.get("sectors", []))
    assets_raw = list(snapshot.payload.get("assets", []))
    matrix_raw = list(snapshot.payload.get("matrix", []))

    known_sectors = sorted({
        str(r.get("sector"))
        for r in [*sectors_raw, *assets_raw]
        if r.get("sector")
    })
    matched_sector: str | None = None
    if sector and sector.strip():
        needle = canonicalize_text(sector).lower()
        for s_name in known_sectors:
            if s_name.lower() == needle or needle in s_name.lower():
                matched_sector = s_name
                break
        if matched_sector is None:
            return ToolOutput(
                tool_name="get_sector_and_ranking",
                status="rejected",
                title=f"Ngành không hợp lệ: {sector}",
                metrics={"requested_sector": sector, "available_sectors": known_sectors},
                warnings=["UNKNOWN_SECTOR"],
                sources=["serving.insight_sector", "serving.screener_score"],
                summary_vi=(
                    f"Không tìm thấy ngành '{sector}' trong Serving. Các ngành hiện có: {', '.join(known_sectors)}."
                ),
                summary_en=(
                    f"Sector '{sector}' not found in Serving. Available sectors: {', '.join(known_sectors)}."
                ),
            )

    warnings: list[str] = []
    if snapshot.source == "preview":
        warnings.append("PREVIEW_SOURCE")
    daily_health = snapshot.lineage.get("daily", {}).get("publish_health")
    if daily_health == "DEGRADED":
        warnings.append("DEGRADED_SCOPE:daily")

    filtered_sectors = [
        s for s in sectors_raw if not matched_sector or str(s.get("sector")) == matched_sector
    ]
    filtered_sectors.sort(
        key=lambda s: float(s["avg_ret_30d"]) if s.get("avg_ret_30d") is not None else float("-inf"),
        reverse=True,
    )

    scoped_assets = [
        a for a in assets_raw if not matched_sector or str(a.get("sector")) == matched_sector
    ]

    def _top_cohort(cohort_status: str) -> list[dict[str, Any]]:
        eligible = [
            a for a in scoped_assets
            if str(a.get("status") or "").upper() == cohort_status and a.get("score") is not None
        ]
        eligible.sort(
            key=lambda a: (float(a["score"]), float(a.get("ret_30d") or float("-inf"))),
            reverse=True,
        )
        return [
            {
                "cohort": cohort_status,
                "symbol": a.get("symbol"),
                "sector": a.get("sector"),
                "sector_rank": a.get("position"),
                "score": round(float(a["score"]), 4),
                "factors": a.get("factors"),
                "ret_7d": a.get("ret_7d"),
                "ret_30d": a.get("ret_30d"),
            }
            for a in eligible[:limit]
        ]

    ranked_top = _top_cohort("RANKED") if status_filter in ("ALL", "RANKED") else []
    partial_top = _top_cohort("PARTIAL") if status_filter in ("ALL", "PARTIAL") else []

    # Distinct sector pairs with >= 20 shared days (matching QuantVision UI rule).
    pair_seen: set[tuple[str, str]] = set()
    corr_pairs: list[dict[str, Any]] = []
    for row in matrix_raw:
        sa, sb = str(row.get("sector_a") or ""), str(row.get("sector_b") or "")
        if not sa or not sb or sa == sb:
            continue
        pair_key = (min(sa, sb), max(sa, sb))
        if pair_key in pair_seen:
            continue
        if matched_sector and matched_sector not in pair_key:
            continue
        pairs_cnt = int(row.get("pairs") or 0)
        corr_val = row.get("corr")
        if pairs_cnt >= 20 and corr_val is not None:
            pair_seen.add(pair_key)
            corr_pairs.append({
                "sector_a": pair_key[0],
                "sector_b": pair_key[1],
                "corr_30d": round(float(corr_val), 4),
                "pair_days": pairs_cnt,
            })
    corr_pairs.sort(key=lambda r: r["corr_30d"], reverse=True)

    as_of_dt = (
        str(filtered_sectors[0].get("day"))
        if filtered_sectors and filtered_sectors[0].get("day")
        else str(snapshot.payload.get("release") or "")
    )
    sector_summary_rows = [
        {
            "sector": s.get("sector"),
            "assets": s.get("asset_count"),
            "avg_ret_7d": s.get("avg_ret_7d"),
            "avg_ret_30d": s.get("avg_ret_30d"),
            "avg_taker_buy_7d": s.get("avg_taker_buy_7d"),
        }
        for s in filtered_sectors
    ]

    display_rows = [*ranked_top, *partial_top] if matched_sector or status_filter != "ALL" else [
        *sector_summary_rows[:5],
        *ranked_top[:limit],
    ]

    top_sec = filtered_sectors[0] if filtered_sectors else None
    top_ranked_str = ", ".join(
        f"{r['symbol']} ({r['score'] * 100:.1f})" for r in ranked_top[:3]
    ) or "không có"
    top_partial_str = ", ".join(
        f"{r['symbol']} ({r['score'] * 100:.1f})" for r in partial_top[:3]
    ) or "không có"
    corr_note_vi = (
        f" Cặp ngành tương quan 30N cao nhất: {corr_pairs[0]['sector_a']}–{corr_pairs[0]['sector_b']} "
        f"({corr_pairs[0]['corr_30d']})."
        if corr_pairs
        else ""
    )
    corr_note_en = (
        f" Highest 30D sector correlation: {corr_pairs[0]['sector_a']}–{corr_pairs[0]['sector_b']} "
        f"({corr_pairs[0]['corr_30d']})."
        if corr_pairs
        else ""
    )

    if matched_sector and top_sec:
        summary_vi = (
            f"Ngành {matched_sector} tại {as_of_dt} UTC ({top_sec.get('asset_count')} mã): "
            f"lợi suất TB 7N {_fmt_pct(top_sec.get('avg_ret_7d'))}, 30N {_fmt_pct(top_sec.get('avg_ret_30d'))}, "
            f"mua chủ động 7N {_fmt_pct(top_sec.get('avg_taker_buy_7d'))}. "
            f"Top RANKED (6/6): {top_ranked_str}. Top PARTIAL (xếp riêng): {top_partial_str}.{corr_note_vi}"
        )
        summary_en = (
            f"Sector {matched_sector} as of {as_of_dt} UTC ({top_sec.get('asset_count')} assets): "
            f"avg 7D return {_fmt_pct(top_sec.get('avg_ret_7d'))}, 30D {_fmt_pct(top_sec.get('avg_ret_30d'))}, "
            f"7D taker buy {_fmt_pct(top_sec.get('avg_taker_buy_7d'))}. "
            f"Top RANKED (6/6): {top_ranked_str}. Top PARTIAL (separate cohort): {top_partial_str}.{corr_note_en}"
        )
    else:
        lead_vi = (
            f"Ngành dẫn đầu 30N là {top_sec['sector']} ({_fmt_pct(top_sec.get('avg_ret_30d'))}, "
            f"{top_sec.get('asset_count')} mã)."
            if top_sec
            else "Chưa có dữ liệu tổng hợp ngành."
        )
        lead_en = (
            f"Top 30D sector is {top_sec['sector']} ({_fmt_pct(top_sec.get('avg_ret_30d'))}, "
            f"{top_sec.get('asset_count')} assets)."
            if top_sec
            else "No sector insight data available."
        )
        summary_vi = (
            f"Xếp hạng ngành & Screener tại {as_of_dt} UTC: {lead_vi} "
            f"Top RANKED (đủ 6/6 nhân tố): {top_ranked_str}. Top PARTIAL (xếp tách riêng): {top_partial_str}.{corr_note_vi}"
        )
        summary_en = (
            f"Sector & Screener rankings as of {as_of_dt} UTC: {lead_en} "
            f"Top RANKED (6/6 factors): {top_ranked_str}. Top PARTIAL (ranked separately): {top_partial_str}.{corr_note_en}"
        )

    return ToolOutput(
        tool_name="get_sector_and_ranking",
        status="ok",
        title=f"Sector & Screener Ranking · {matched_sector or 'All Sectors'} ({as_of_dt} UTC)",
        metrics={
            "as_of_dt": as_of_dt,
            "sector_filter": matched_sector,
            "ranking_status_filter": status_filter,
            "sectors": sector_summary_rows,
            "top_ranked": ranked_top,
            "top_partial": partial_top,
            "top_correlations": corr_pairs[:5],
            "cohorts_separated": True,
        },
        rows=display_rows[:12],
        warnings=warnings,
        sources=["serving.insight_sector", "serving.screener_score", "serving.fact_sector_corr_matrix"],
        summary_vi=summary_vi,
        summary_en=summary_en,
    )


def execute_tool(
    tool_name: str,
    arguments: dict[str, Any],
    snapshot: HarnessSnapshot,
    *,
    now_utc: datetime | None = None,
) -> ToolOutput:
    """Dispatch a validated allowlisted tool call to its deterministic Python implementation."""
    if tool_name == "explain_screener_score":
        return explain_screener_score(snapshot, str(arguments.get("symbol", "")))
    if tool_name == "get_market_orderflow":
        hours = arguments.get("hours", 24)
        try:
            hours_int = int(hours) if hours is not None else 24
        except (TypeError, ValueError):
            hours_int = 24
        cmp_sym = arguments.get("compare_symbol")
        return get_market_orderflow(
            snapshot,
            str(arguments.get("symbol", "")),
            hours=hours_int,
            compare_symbol=str(cmp_sym) if cmp_sym else None,
        )
    if tool_name == "get_defi_and_options":
        return get_defi_and_options(snapshot, str(arguments.get("symbol", "")), now_utc=now_utc)
    if tool_name == "get_data_quality":
        sym = arguments.get("symbol")
        return get_data_quality(snapshot, str(sym) if sym else None, now_utc=now_utc)
    if tool_name == "get_sector_and_ranking":
        top_n = arguments.get("top_n", 5)
        try:
            top_n_int = int(top_n) if top_n is not None else 5
        except (TypeError, ValueError):
            top_n_int = 5
        sec = arguments.get("sector")
        st = arguments.get("ranking_status", "ALL")
        return get_sector_and_ranking(
            snapshot,
            sector=str(sec) if sec else None,
            ranking_status=str(st) if st else "ALL",
            top_n=top_n_int,
        )
    if tool_name == "get_metric_definition":
        return get_metric_definition(snapshot, str(arguments.get("query", "")))
    return ToolOutput(
        tool_name=tool_name,
        status="rejected",
        title="Unauthorized tool",
        warnings=["UNAUTHORIZED_TOOL"],
        sources=[],
        summary_vi=f"Công cụ '{tool_name}' không nằm trong danh sách được phép.",
        summary_en=f"Tool '{tool_name}' is not in the approved read-only registry.",
    )


def estimate_default_cutoff_age(cutoff_str: str | None, now_utc: datetime) -> timedelta | None:
    dt = _parse_iso_utc(cutoff_str)
    return (now_utc - dt) if dt else None
