"""Re-fetch flagged UTC days and hourly evidence, preserving both venue prices."""

import argparse
import hashlib
import json
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx

from scripts.probe_market_apis import (
    DAY, ROOT, Capture, ReplayCapture, candle_profile, fetch_candles, json_text,
    reconcile, rollup_check,
)


def baseline_cases(folder):
    context = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    archive = ReplayCapture(Path(context.get("source_archive", folder)))
    cases = []
    start, end = context["windows"]["1d"]
    for asset in context["universe"]:
        if not report["assets"][asset["symbol"]]["cross_exchange"]["over_threshold"]:
            continue
        bars = {}
        for venue, key in [("binance", "binance_symbol"), ("okx", "okx_inst_id")]:
            rows = fetch_candles(archive, venue, asset[key], "1d", start, end)
            _, bars[venue] = candle_profile(rows, venue, "1d", start, end)
        comparison = reconcile(bars["binance"], bars["okx"], Decimal(str(context["threshold_pct"])))
        for outlier in comparison["outliers"]:
            cases.append({"symbol": asset["symbol"], "binance_symbol": asset["binance_symbol"],
                          "okx_inst_id": asset["okx_inst_id"], "baseline": outlier})
    if len(cases) > 50:
        raise ValueError("More than 50 flagged days; explicitly narrow the input report")
    return {"cases": cases, "threshold_pct": context["threshold_pct"],
            "source_report_sha256": hashlib.sha256((folder / "report.json").read_bytes()).hexdigest(),
            "created_at": datetime.now(UTC).isoformat()}


def investigate(capture, context):
    results = []
    threshold = Decimal(str(context["threshold_pct"]))
    for case in context["cases"]:
        ts = int(datetime.fromisoformat(case["baseline"]["bar_ts"]).timestamp()) * 1000
        result = {"symbol": case["symbol"], "baseline": case["baseline"], "venues": {}}
        daily = {}
        try:
            for venue, key in [("binance", "binance_symbol"), ("okx", "okx_inst_id")]:
                sets, profiles = {}, {}
                for interval in ["1d", "1h"]:
                    rows = fetch_candles(capture, venue, case[key], interval, ts, ts + DAY,
                                         label_prefix=f"{case['symbol']}/{ts}/")
                    profiles[interval], sets[interval] = candle_profile(rows, venue, interval, ts, ts + DAY)
                    if any(profiles[interval][k] for k in ["missing_bars", "invalid_rows", "duplicate_keys"]):
                        raise ValueError(f"{venue} {interval} evidence incomplete")
                daily[venue] = sets["1d"]
                result["venues"][venue] = {
                    "profiles": profiles, "daily_close": str(daily[venue][ts]["close"]),
                    "close_changed_since_baseline": daily[venue][ts]["close"] != Decimal(case["baseline"][f"{venue}_close"]),
                    "hourly_close_agrees": sets["1h"][max(sets["1h"])]["close"] == daily[venue][ts]["close"],
                    "hourly_daily": rollup_check(sets["1h"], sets["1d"]),
                }
            result["refetched"] = reconcile(daily["binance"], daily["okx"], threshold)
            closes_agree = all(v["hourly_close_agrees"] for v in result["venues"].values())
            result["status"] = ("persistent_venue_difference" if result["refetched"]["over_threshold"] else "not_reproduced") if closes_agree else "source_timeframe_inconsistency"
            result["action"] = "retain_binance_primary_and_both_venue_values; require_review_before_fallback"
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
            result |= {"status": "inconclusive", "reason": str(exc)}
        results.append(result)
        print(case["symbol"], case["baseline"]["bar_ts"], result["status"], flush=True)
    return {"threshold_pct": context["threshold_pct"], "cases": results,
            "summary": dict(Counter(r["status"] for r in results)),
            "limit": "Re-fetch and hourly agreement identify reproducible discrepancies, not their economic cause."}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--source", type=Path)
    mode.add_argument("--replay", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.replay:
        context = json.loads((args.replay / "run.json").read_text(encoding="utf-8"))
        report = investigate(ReplayCapture(args.replay), context)
        original = json.loads((args.replay / "report.json").read_text(encoding="utf-8"))
        if json.loads(json_text(report)) != original:
            raise ValueError("audit replay mismatch")
        print("PASS price investigation replay, no HTTP client created")
        return 0
    context = baseline_cases(args.source)
    output = args.output or ROOT / ".local/api-quality" / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ-price-audit")
    output.mkdir(parents=True, exist_ok=False)
    (output / "run.json").write_text(json_text(context) + "\n", encoding="utf-8")
    with httpx.Client(timeout=20, headers={"Accept-Encoding": "gzip"}) as client:
        report = investigate(Capture(output, client), context)
    (output / "report.json").write_text(json_text(report) + "\n", encoding="utf-8")
    print(json_text(report["summary"]), flush=True)
    return 2 if any(r["status"] == "inconclusive" for r in report["cases"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
