"""R13/R22 Automatic Selective Gap Repair, Listing/Delisting Classification & Recovery Policy.

Reuses the existing StateStore Gap Registry (`state.known_gaps`), Raw-first selective replay
(`src.ingestion.replay`), bounded single-slot backfill (`src.ingestion.batch_runner`), and
physical Bronze Parquet verification — without introducing any long-running background daemon.
"""
from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow.parquet as pq

from src.common.config import PipelineConfig
from src.ingestion.batch_runner import run as run_batch
from src.ingestion.replay import execute_replay, plan_replay
from src.ingestion.state_store import StateStore, connect
from src.providers.market import BASES

RETRY_SCHEDULE_HOURS = (1, 3, 6, 24)
DELISTED_EXCHANGE_STATES = frozenset({"BREAK", "DELISTED", "HALT", "SUSPEND", "PRE_DELISTING"})
DATASET_TO_KEY = {
    "binance_ohlcv_1h": "binance_1h",
    "binance_ohlcv_1d": "binance_1d",
    "okx_ohlcv_1d": "okx_1d",
}


def classify_gap_escalation(first_detected_at: datetime, now_utc: datetime) -> dict[str, object]:
    """Map elapsed gap age onto the v0.0.5 recovery & alerting policy."""
    age_hours = max(0.0, (now_utc - first_detected_at.astimezone(UTC)).total_seconds() / 3600.0)
    next_delay = next((h - age_hours for h in RETRY_SCHEDULE_HOURS if h > age_hours), None)
    if age_hours >= 24.0:
        return {"tier": "check_listing_24h", "severity": "critical", "next_retry_hours": None, "escalate": True}
    if age_hours >= 6.0:
        return {"tier": "critical_6h", "severity": "critical", "next_retry_hours": next_delay, "escalate": False}
    if age_hours >= 3.0:
        return {"tier": "warning_3h", "severity": "warning", "next_retry_hours": next_delay, "escalate": False}
    if age_hours >= 1.0:
        return {"tier": "repair_1h", "severity": "info", "next_retry_hours": next_delay, "escalate": False}
    return {"tier": "initial_retry", "severity": "info", "next_retry_hours": next_delay, "escalate": False}


def verify_bar_in_bronze(lake_root: Path, dataset: str, symbol: str, bar_ts: datetime) -> bool:
    """Physically verify that `(symbol, bar_ts)` exists with valid close > 0 in Bronze Parquet."""
    ts_utc = bar_ts.astimezone(UTC)
    part = Path(lake_root) / "bronze" / dataset / f"dt={ts_utc.date()}" / "part-0.parquet"
    if not part.is_file():
        return False
    venue, interval = DATASET_TO_KEY[dataset].split("_")
    rows = pq.ParquetFile(part).read(columns=["symbol", "venue", "interval", "bar_ts", "close"]).to_pylist()
    matches = [
        row["close"] for row in rows
        if (row["symbol"], row["venue"], row["interval"], row["bar_ts"]) == (symbol, venue, interval, ts_utc)
    ]
    return len(matches) == 1 and matches[0] is not None and matches[0] > 0


def build_default_repair_fn(
    cfg: PipelineConfig,
    state: StateStore,
    *,
    client: httpx.Client | None = None,
    publish_fn: Callable[[dict[str, object]], None] | None = None,
) -> Callable[[dict[str, object]], bool]:
    """Build real self-healing repair executor: Raw-first replay -> bounded API backfill -> Bronze verify."""

    def _repair(gap: dict[str, object]) -> bool:
        symbol = str(gap["symbol"])
        interval = str(gap["interval"])
        dataset = str(gap["dataset"])
        bar_ts = gap["bar_ts"].astimezone(UTC)
        step = timedelta(hours=1) if interval == "1h" else timedelta(days=1)
        window_end = bar_ts + step

        dataset_key = DATASET_TO_KEY.get(dataset)
        if not dataset_key or dataset_key != f"{gap['venue']}_{interval}":
            raise ValueError("Gap dataset does not match its venue and interval")
        if verify_bar_in_bronze(cfg.lake_root, dataset, symbol, bar_ts):
            return True
        # Only absence of a verified Raw slot warrants an API call. Never hide replay failures.
        plan = plan_replay(cfg, dataset, [symbol], bar_ts, window_end)
        if plan["per_symbol"][symbol]["raw_covered_slots"]:
            execute_replay(cfg, state, dataset, [symbol], bar_ts, window_end)
        else:
            single_cfg = replace(
                PipelineConfig.load(symbol, str(cfg.lake_root), cfg.state_prefix),
                values=cfg.values,
            )
            run_batch(
                single_cfg, state, job="backfill", dataset=dataset_key,
                start=bar_ts, end=window_end, client=client,
            )

        # Step 3: Physical Bronze verification — never resolve a gap without confirmed Bronze data.
        recovered = verify_bar_in_bronze(cfg.lake_root, dataset, symbol, bar_ts)
        if recovered and publish_fn is not None:
            publish_fn(gap)
        return recovered

    return _repair


def build_default_listing_check_fn(
    cfg: PipelineConfig,
    *,
    client: httpx.Client | None = None,
) -> Callable[[str, str], dict[str, object]]:
    """Query live exchange metadata to check listing/delisting status for >=24h persistent gaps."""
    by_symbol = {a["symbol"]: a for a in cfg.universe}

    def _check(symbol: str, venue: str) -> dict[str, object]:
        asset = by_symbol.get(symbol)
        if not asset:
            return {}
        owned = client is None
        http = client or httpx.Client(timeout=15)
        try:
            if venue == "binance":
                pair = asset.get("binance_symbol")
                if not pair:
                    return {}
                resp = http.get(BASES["binance"] + "/api/v3/exchangeInfo", params={"symbol": pair})
                if resp.status_code != 200:
                    return {}
                symbols = resp.json().get("symbols", [])
                return {"status": symbols[0].get("status")} if symbols else {}
            if venue == "okx":
                inst = asset.get("okx_inst_id")
                if not inst:
                    return {}
                resp = http.get(BASES["okx"] + "/api/v5/public/instruments", params={"instType": "SPOT", "instId": inst})
                if resp.status_code != 200:
                    return {}
                rows = resp.json().get("data", [])
                return {"status": rows[0].get("state")} if rows else {}
            return {}
        except Exception:
            return {}
        finally:
            if owned:
                http.close()

    return _check


def run_gap_repair(
    state: StateStore,
    *,
    now_utc: datetime | None = None,
    repair_fn: Callable[[dict[str, object]], bool] | None = None,
    listing_check_fn: Callable[[str, str], dict[str, object]] | None = None,
    dry_run: bool = False,
) -> dict[str, object]:
    """Process due open gaps from `state.known_gaps` following the v0.0.5 escalation policy.

    - Never auto-marks a gap `CONFIRMED_UNAVAILABLE` merely after 3 retries.
    - Escalates persistent >=24h gaps to `MANUAL_REVIEW` after inspecting exchange listing/delisting status.
    - Resolves gaps immediately when `repair_fn(gap)` succeeds and advances `complete_watermark`
      when no earlier unresolved gap remains.
    """
    ref_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    due_gaps = state.list_gaps(status=("DETECTED", "RETRYING"), due_before=ref_now, limit=50)
    actions: list[dict[str, object]] = []
    resolved = 0
    retrying = 0
    escalated = 0

    for gap in due_gaps:
        symbol = str(gap["symbol"])
        venue = str(gap["venue"])
        interval = str(gap["interval"])
        dataset = str(gap["dataset"])
        bar_ts = gap["bar_ts"].astimezone(UTC)
        first_detected = gap["first_detected_at"].astimezone(UTC)
        policy = classify_gap_escalation(first_detected, ref_now)

        if dry_run:
            actions.append({
                "symbol": symbol,
                "venue": venue,
                "interval": interval,
                "dataset": dataset,
                "bar_ts": bar_ts.isoformat(),
                "current_status": gap["status"],
                "retry_count": int(gap["retry_count"]),
                "planned_tier": policy["tier"],
                "severity": policy["severity"],
                "dry_run": True,
            })
            continue

        recovered = False
        failure = None
        if repair_fn is not None:
            try:
                recovered = bool(repair_fn(gap))
            except (ValueError, OSError, httpx.HTTPError) as exc:
                # A corrupt archive or removed ticker must not starve later due keys.
                # Keep the gap open and record the error class without exposing provider data.
                failure = type(exc).__name__

        if recovered:
            state.resolve_gap(
                symbol=symbol, venue=venue, interval=interval, bar_ts=bar_ts,
                resolved_at=ref_now, reason="resolved_by_selective_repair",
            )
            if state.earliest_open_gap(symbol, dataset) is None:
                obs = state.get_observed_watermark(symbol, dataset)
                if obs is not None:
                    state.record(
                        f"repair-{ref_now.strftime('%Y%m%dT%H%M%SZ')}",
                        symbol, dataset, "ok", 1,
                        {"repaired_bar_ts": bar_ts.isoformat()},
                        obs, observed_watermark=obs, complete_watermark=obs,
                    )
            resolved += 1
            actions.append({
                "symbol": symbol, "venue": venue, "interval": interval,
                "bar_ts": bar_ts.isoformat(), "outcome": "RESOLVED",
                "severity": "resolved",
            })
            continue

        if policy["escalate"]:
            listing_info = listing_check_fn(symbol, venue) if listing_check_fn is not None else {}
            exch_status = str(listing_info.get("status") or "").upper()
            if exch_status in DELISTED_EXCHANGE_STATES:
                reason = f"delisted_or_halted:{exch_status}"
            else:
                reason = "persistent_gap_over_24h_requires_manual_review"
            state.escalate_gap(
                symbol=symbol, venue=venue, interval=interval, bar_ts=bar_ts,
                status="MANUAL_REVIEW", reason=reason, now=ref_now,
            )
            escalated += 1
            actions.append({
                "symbol": symbol, "venue": venue, "interval": interval,
                "bar_ts": bar_ts.isoformat(), "outcome": "MANUAL_REVIEW",
                "severity": "critical", "reason": reason,
            })
            continue

        # Anchor tiers to detection time, even when the hourly task starts late.
        next_retry = ref_now + timedelta(hours=policy["next_retry_hours"])
        attempts = state.mark_gap_retrying(
            symbol=symbol, venue=venue, interval=interval, bar_ts=bar_ts,
            next_retry_at=next_retry, reason=f"retry_pending:{failure or policy['tier']}", now=ref_now,
        )
        retrying += 1
        actions.append({
            "symbol": symbol, "venue": venue, "interval": interval,
            "bar_ts": bar_ts.isoformat(), "outcome": "RETRYING",
            "retry_count": attempts, "next_retry_at": next_retry.isoformat(), "error": failure,
            "severity": policy["severity"],
        })

    sync_health = getattr(state, "sync_ingestion_health", None)
    if sync_health is not None and not dry_run:
        sync_health(now_utc=ref_now)

    return {
        "checked_at_utc": ref_now.isoformat(),
        "due_gaps": len(due_gaps),
        "resolved": resolved,
        "retrying": retrying,
        "escalated": escalated,
        "dry_run": dry_run,
        "actions": actions,
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-uri", default=None)
    parser.add_argument("--state-table-prefix", default="")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    cfg = PipelineConfig.load(None, args.lake_uri, args.state_table_prefix)
    with connect("owner") as conn:
        store = StateStore(conn, cfg.state_prefix)
        repair_fn = None if args.dry_run else build_default_repair_fn(cfg, store)
        listing_fn = None if args.dry_run else build_default_listing_check_fn(cfg)
        result = run_gap_repair(
            store,
            repair_fn=repair_fn,
            listing_check_fn=listing_fn,
            dry_run=args.dry_run,
        )
    print(json.dumps(result, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
