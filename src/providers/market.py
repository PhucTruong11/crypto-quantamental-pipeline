"""Bounded source discovery. Writes isolated evidence, never warehouse state."""

import argparse
import csv
import gzip
import hashlib
import json
import os
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx
import yaml

from src.common.lake_writer import atomic_write

ROOT = Path(__file__).resolve().parents[2]
HOUR = 3_600_000
DAY = 24 * HOUR
BASES = {"binance": "https://data-api.binance.vision", "okx": "https://www.okx.com",
         "defillama": "https://api.llama.fi"}


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).isoformat()


def json_text(value):
    return json.dumps(value, ensure_ascii=False, indent=2, default=str, allow_nan=False)


def decode_payload(body, url):
    payload = json.loads(body, parse_float=Decimal)
    path = httpx.URL(url).path
    if httpx.URL(url).host == "www.okx.com":
        if not isinstance(payload, dict) or payload.get("code") != "0":
            raise ValueError(f"OKX business error: {payload}")
    key = {"/api/v3/exchangeInfo": "symbols", "/api/v5/public/instruments": "data",
           "/api/v5/market/history-candles": "data", "/overview/fees": "protocols"}.get(path)
    rows = payload.get(key) if key and isinstance(payload, dict) else payload
    if path in {"/api/v3/exchangeInfo", "/api/v5/public/instruments", "/overview/fees",
                "/protocols", "/v2/chains", "/api/v3/klines", "/api/v5/market/history-candles"}:
        if not isinstance(rows, list):
            raise ValueError(f"unexpected schema for {path}: expected list")
        if path not in {"/api/v3/klines", "/api/v5/market/history-candles"} and not all(isinstance(r, dict) for r in rows):
            raise ValueError(f"unexpected row schema for {path}")
    return payload


class Capture:
    def __init__(self, folder, client, retries=4, pause=0.15, weight_threshold=3000, writer=None, universe_version=None):
        self.folder, self.client, self.retries, self.pause = folder, client, retries, pause
        self.weight_threshold = weight_threshold
        self.blocked = set()
        self.writer, self.manifest_lock = writer, threading.Lock()
        self.universe_version = universe_version
        (folder / "raw").mkdir(exist_ok=True)

    def get(self, label, url, params=None):
        host = httpx.URL(url).host
        if host in self.blocked:
            raise ValueError(f"host blocked earlier in run: {host}")
        for attempt in range(self.retries + 1):
            time.sleep(self.pause)
            started = time.perf_counter()
            try:
                response = self.client.get(url, params=params)
            except httpx.TransportError:
                if attempt == self.retries:
                    raise
                time.sleep(2 ** attempt)
                continue
            body = response.content  # Decoded HTTP body, before any JSON parse/reserialization.
            rel = f"raw/{uuid.uuid4().hex}.json.gz"
            atomic_write(self.folder / rel, gzip.compress(body))
            record = {"label": label, "url": str(response.url), "status": response.status_code,
                      "received_at": datetime.now(UTC).isoformat(), "attempt": attempt,
                      "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                      "decoded_bytes": len(body), "file": rel,
                      "body_sha256": hashlib.sha256(body).hexdigest(),
                      "headers": {k: v for k, v in response.headers.items()
                                  if k in {"date", "content-type", "content-encoding", "retry-after",
                                           "x-mbx-used-weight-1m", "last-modified", "age"}}}
            if self.writer is not None:
                record["run_id"] = self.folder.name
                if self.universe_version is not None:
                    record["universe_version"] = self.universe_version
                parts = label.split("/")
                dataset = f"ohlcv_{parts[2]}" if len(parts) == 4 else parts[-1].lower()
                record["business_raw_file"] = self.writer.raw(parts[0], dataset, body, record.copy())
            with self.manifest_lock:
                with (self.folder / "manifest.jsonl").open("a", encoding="utf-8") as handle:
                    handle.write(json.dumps(record) + "\n")
                    handle.flush()
                    os.fsync(handle.fileno())
            if int(response.headers.get("X-MBX-USED-WEIGHT-1M", "0")) >= self.weight_threshold:
                self.blocked.add(host)
                raise ValueError("shared Binance weight exceeds probe budget; host stopped for this run")
            if response.status_code in {418, 451}:
                self.blocked.add(host)
            if response.status_code in {429, 500, 502, 503, 504} and attempt < self.retries:
                delay = 2 ** attempt
                if header := response.headers.get("Retry-After"):
                    try:
                        delay = max(0, float(header))
                    except ValueError:
                        delay = max(0, (parsedate_to_datetime(header) - datetime.now(UTC)).total_seconds())
                if delay > 60:
                    self.blocked.add(host)
                    raise ValueError(f"Retry-After {delay}s exceeds probe wait budget")
                time.sleep(delay)
                continue
            response.raise_for_status()
            return decode_payload(body, url)
        raise RuntimeError("request exhausted")


class ReplayCapture:
    """Same reads from checksum-verified local evidence, with no HTTP client."""

    def __init__(self, folder):
        self.folder = folder
        self.records = {r["label"]: r for line in (folder / "manifest.jsonl").read_text().splitlines()
                        if (r := json.loads(line))}

    def get(self, label, url, params=None):
        record = self.records[label]
        body = gzip.decompress((self.folder / record["file"]).read_bytes())
        if hashlib.sha256(body).hexdigest() != record["body_sha256"]:
            raise ValueError(f"checksum mismatch for {label}")
        if record["status"] != 200:
            raise ValueError(f"archived HTTP {record['status']}")
        return decode_payload(body, url)


def fetch_candles(capture, venue, instrument, interval, start, end, label_prefix=""):
    rows, cursor, step = [], start if venue == "binance" else end, HOUR if interval == "1h" else DAY
    # Bounded pages also detect an API that ignores its pagination cursor.
    for page in range((end - start) // (step * (1000 if venue == "binance" else 300)) + 3):
        if venue == "binance":
            path = "/api/v3/klines"
            params = {"symbol": instrument, "interval": interval, "startTime": cursor,
                      "endTime": end - 1, "limit": min(1000, max(1, (end - cursor) // step)), "timeZone": "0"}
        else:
            path = "/api/v5/market/history-candles"
            params = {"instId": instrument, "bar": "1H" if interval == "1h" else "1Dutc",
                      "after": cursor, "limit": min(300, max(1, (cursor - start) // step))}
        payload = capture.get(f"{label_prefix}{venue}/{instrument}/{interval}/{page}", BASES[venue] + path, params)
        batch = payload if venue == "binance" else payload["data"]
        if not isinstance(batch, list):
            raise ValueError("expected candle array")
        if not batch:
            return rows
        rows.extend(batch)
        times = [int(row[0]) for row in batch]
        next_cursor = max(times) + step if venue == "binance" else min(times)
        if (venue == "binance" and next_cursor <= cursor) or (venue == "okx" and next_cursor >= cursor):
            raise ValueError("pagination cursor did not advance")
        cursor = next_cursor
        if (venue == "binance" and cursor >= end) or (venue == "okx" and cursor <= start):
            return rows
    raise ValueError("pagination exceeded bounded page budget")


def candle_profile(rows, venue, interval, start, end):
    step = HOUR if interval == "1h" else DAY
    counts = Counter()
    keys, bars, errors = set(), {}, []
    for row in rows:
        try:
            if not isinstance(row, list) or len(row) != (12 if venue == "binance" else 9):
                raise ValueError("unexpected candle field count")
            ts = int(row[0])
            if ts + step > end:
                counts["open_or_future_rows"] += 1
                continue
            if ts < start:
                counts["outside_window_rows"] += 1
                continue
            if venue == "okx" and row[8] != "1":
                counts["unconfirmed_rows"] += 1
                continue
            if ts % step:
                raise ValueError("candle is not UTC-aligned")
            if ts in keys:
                counts["duplicate_keys"] += 1
            keys.add(ts)
            o, h, low, c, v = [Decimal(str(x)) for x in row[1:6]]
            quote = Decimal(str(row[7]))
            if not all(x.is_finite() for x in [o, h, low, c, v, quote]):
                raise ValueError("nonfinite numeric value")
            if min(o, h, low, c) <= 0 or not low <= min(o, c) <= max(o, c) <= h or min(v, quote) < 0:
                raise ValueError("OHLC/volume invariant")
            if venue == "binance":
                taker, taker_quote = Decimal(str(row[9])), Decimal(str(row[10]))
                if (int(row[6]) != ts + step - 1 or int(row[8]) != row[8] or row[8] < 0
                        or not taker.is_finite() or not taker_quote.is_finite()
                        or not 0 <= taker <= v or not 0 <= taker_quote <= quote):
                    raise ValueError("close time/trade count/taker-volume invariant")
            bar = {"ts": ts, "open": o, "high": h, "low": low, "close": c,
                   "base_volume": v, "quote_volume": quote}
            if ts in bars and bars[ts] != bar:
                counts["conflicting_duplicates"] += 1
            bars[ts] = bar
            counts["zero_volume_rows"] += v == 0
        except (ValueError, TypeError, IndexError, InvalidOperation) as exc:
            counts["invalid_rows"] += 1
            if len(errors) < 5:
                errors.append({"row": row, "reason": str(exc)})
    expected = set(range(start, end, step))
    missing = sorted(expected - bars.keys())
    profile = {k: counts[k] for k in ["duplicate_keys", "conflicting_duplicates", "invalid_rows",
               "open_or_future_rows", "unconfirmed_rows", "outside_window_rows", "zero_volume_rows"]}
    profile.update({"rows_received": len(rows), "valid_unique_bars": len(bars),
                    "expected_bars": len(expected), "missing_bars": len(missing),
                    "coverage_pct": 100 * len(bars) / len(expected),
                    "missing_sample": [iso(t) for t in missing[:10]], "invalid_sample": errors,
                    "latest_bar": iso(max(bars)) if bars else None,
                    "lag_hours": (end - step - max(bars)) / HOUR if bars else None,
                    "base_volume_total": str(sum((r["base_volume"] for r in bars.values()), Decimal(0))),
                    "quote_volume_total": str(sum((r["quote_volume"] for r in bars.values()), Decimal(0)))})
    return profile, bars


def listing_coverage(profile, bars, start, end, listed_at, step=DAY):
    listed_slot = int(listed_at) // step * step if listed_at else start
    available_start = min(end, max(start, listed_slot))
    expected = set(range(available_start, end, step))
    missing = sorted(expected - bars.keys())
    return profile | {
        "listed_at": iso(int(listed_at)) if listed_at else None,
        "partial_listing_day": iso(listed_slot) if listed_at and int(listed_at) % step else None,
        "pre_listing_bars": (available_start - start) // step,
        "expected_available_bars": len(expected),
        "unexpected_missing_bars": len(missing),
        "unexpected_missing_sample": [iso(t) for t in missing[:10]],
        "bars_before_listing": len(set(bars) - expected),
        "available_coverage_pct": 100 * len(expected & bars.keys()) / len(expected) if expected else None,
    }


def mapped_rows(rows, slug, chain=False):
    if not slug:
        return []
    direct = [r for r in rows if str(r.get("name") if chain else r.get("slug", "")).casefold() == slug.casefold()]
    # A published parent total takes precedence over children, preventing double counting.
    return direct or [r for r in rows if r.get("parentProtocol") == f"parent#{slug}"]


def metric(rows, key, configured, *, allow_negative=False):
    result = {"value": None, "source_rows": len(rows),
              "sources": [r.get("slug", r.get("name")) for r in rows],
              "is_complete": False, "observed_partial_sum": None, "coverage_pct": None}
    if not configured:
        return result | {"status": "not_configured"}
    if not rows:
        return result | {"status": "missing_mapping"}
    ids = [r.get("id", r.get("slug", r.get("name"))) for r in rows]
    if len(set(ids)) != len(ids):
        return result | {"status": "ambiguous_mapping"}
    try:
        missing = [r.get("slug", r.get("name")) for r in rows if r.get(key) is None]
        values = [Decimal(str(r[key])) for r in rows if r.get(key) is not None]
        if any(not v.is_finite() or (not allow_negative and v < 0) for v in values):
            raise ValueError("invalid metric")
        result |= {"missing_sources": missing, "valid_source_rows": len(values),
                   "coverage_pct": 100 * len(values) / len(rows)}
        if missing:
            return result | {"status": "partial" if values else "unavailable",
                             "observed_partial_sum": str(sum(values, Decimal(0))) if values else None}
        return result | {"status": "ok", "value": str(sum(values, Decimal(0))), "is_complete": True}
    except (InvalidOperation, ValueError):
        return result | {"status": "invalid_metric"}


def fundamental_profile(asset, protocols, chains, fees, revenue, absences=None):
    chain, tvl_slug, fees_slug = asset["chain_name"], asset["tvl_slug"], asset["fees_slug"]
    tvl_rows = mapped_rows(chains, chain, chain=True) if chain else mapped_rows(protocols, tvl_slug)
    result = {"tvl_usd": metric(tvl_rows, "tvl", chain or tvl_slug)}
    for name, rows in [("fees", fees), ("revenue", revenue)]:
        selected = mapped_rows(rows, fees_slug)
        allow_negative = name == "revenue"
        for period in ["24h", "7d", "30d"]:
            result[f"{name}_{period}_usd"] = metric(
                selected, f"total{period}", fees_slug, allow_negative=allow_negative
            )
    for family, absence in (absences or {}).items():
        names = ["tvl_usd"] if family == "tvl" else [f"{family}_{p}_usd" for p in ["24h", "7d", "30d"]]
        selector = (chain or tvl_slug) if family == "tvl" else fees_slug
        for name in names:
            if selector == absence["selector"] and result[name]["status"] == "missing_mapping":
                result[name] |= {"status": "source_unavailable", "reason": absence["reason"],
                                 "reviewed_on": absence["reviewed_on"]}
    return result


def reconcile(left, right, threshold):
    differences = [{"bar_ts": iso(ts), "binance_close": str(left[ts]["close"]),
                    "okx_close": str(right[ts]["close"]),
                    "diff_pct": abs(left[ts]["close"] - right[ts]["close"]) / left[ts]["close"] * 100}
                   for ts in sorted(left.keys() & right.keys())]
    return {"matched_bars": len(differences),
            "over_threshold": sum(r["diff_pct"] > threshold for r in differences),
            "max_close_diff_pct": str(max((r["diff_pct"] for r in differences), default=Decimal(0))),
            "outliers": [r for r in differences if r["diff_pct"] > threshold],
            "primary_venue": "binance", "automatic_fallback_allowed": False,
            "worst_samples": sorted(differences, key=lambda r: r["diff_pct"], reverse=True)[:5]}


def rollup_check(hourly, daily):
    differences, checked = [], 0
    for day in sorted({t // DAY * DAY for t in hourly}):
        times = list(range(day, day + DAY, HOUR))
        if day not in daily or not all(t in hourly for t in times):
            continue
        checked += 1
        rows, d = [hourly[t] for t in times], daily[day]
        actual = {"open": rows[0]["open"], "high": max(r["high"] for r in rows),
                  "low": min(r["low"] for r in rows), "close": rows[-1]["close"],
                  "base_volume": sum((r["base_volume"] for r in rows), Decimal(0)),
                  "quote_volume": sum((r["quote_volume"] for r in rows), Decimal(0))}
        deltas = {k: str(actual[k] - d[k]) for k in actual
                  if abs(actual[k] - d[k]) > Decimal("0.00000001")}
        if deltas:
            differences.append({"day": iso(day), "deltas": deltas})
    return {"complete_days_checked": checked, "mismatched_days": len(differences),
            "tolerance_absolute": "0.00000001", "samples": differences[:5]}


def probe(capture, context):
    report = {"report_version": 2, "as_of": iso(context["end"]), "windows": context["windows"],
              "assets": {}, "errors": [], "scope": "isolated API discovery, no warehouse/watermark publication"}

    def attempt(label, url, params=None):
        try:
            return capture.get(label, url, params)
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
            report["errors"].append({"request": label, "reason": str(exc)})
            return None

    bn = ok = None
    datasets = context.get("datasets", ["binance_1h", "binance_1d", "okx_1d"])
    if any(key.startswith("binance_") for key in datasets):
        bn = attempt("binance/exchangeInfo", BASES["binance"] + "/api/v3/exchangeInfo")
    if "okx_1d" in datasets:
        ok = attempt("okx/instruments", BASES["okx"] + "/api/v5/public/instruments", {"instType": "SPOT"})
    binance_info = {r["symbol"]: r for r in bn["symbols"]} if bn else {}
    okx_info = {r["instId"]: r for r in ok["data"]} if ok else {}
    def inspect_asset(asset):
        from decimal import getcontext
        getcontext().prec = context.get("decimal_precision", 28)
        symbol = asset["symbol"]
        item = {"candles": {}, "instruments": {}, "fundamentals": {}}
        bar_sets = {}
        for venue, instrument in [("binance", asset["binance_symbol"]), ("okx", asset["okx_inst_id"])]:
            info = (binance_info if venue == "binance" else okx_info).get(instrument, {})
            status = info.get("status" if venue == "binance" else "state")
            base, quote = info.get("baseAsset", info.get("baseCcy")), info.get("quoteAsset", info.get("quoteCcy"))
            listed_ms = info.get("listTime") or info.get("onboardDate") or asset.get("listed_at_ms")
            item["instruments"][venue] = {"instrument": instrument, "status": status,
                                          "base": base, "quote": quote, "listed_at_ms": listed_ms}
            ready = status == ("TRADING" if venue == "binance" else "live") and base == symbol and quote == "USDT"
            for interval in (["1h", "1d"] if venue == "binance" else ["1d"]):
                key = f"{venue}_{interval}"
                if key not in datasets:
                    continue
                if not ready:
                    item["candles"][key] = {"status": "not_configured" if not instrument else "instrument_unavailable"}
                    continue
                own = context.get("asset_windows", {}).get(symbol, {})
                start, end = own.get(key, own.get(interval, context["windows"][interval]))
                try:
                    rows = fetch_candles(capture, venue, instrument, interval, start, end)
                    profile, bars = candle_profile(rows, venue, interval, start, end)
                    missing_key = "missing_bars"
                    if venue == "okx" or listed_ms:
                        step = HOUR if interval == "1h" else DAY
                        profile = listing_coverage(profile, bars, start, end, listed_ms, step=step)
                        missing_key = "unexpected_missing_bars"
                    profile["status"] = "ok" if not any(profile[k] for k in [missing_key, "invalid_rows", "duplicate_keys"]) else "review"
                    if (venue == "okx" or listed_ms) and (profile["bars_before_listing"] or not profile["expected_available_bars"]):
                        profile["status"] = "review"
                    item["candles"][key], bar_sets[key] = profile, bars
                except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
                    item["candles"][key] = {"status": "error", "reason": str(exc)}
                    report["errors"].append({"request": key + "/" + symbol, "reason": str(exc)})
        item["cross_exchange"] = reconcile(bar_sets.get("binance_1d", {}), bar_sets.get("okx_1d", {}),
                                            Decimal(str(context["threshold_pct"])))
        item["hourly_daily"] = rollup_check(bar_sets.get("binance_1h", {}), bar_sets.get("binance_1d", {}))
        print(symbol, {k: v["status"] for k, v in item["candles"].items()}, flush=True)
        return symbol, item

    with ThreadPoolExecutor(max_workers=context.get("max_workers", 1)) as pool:
        report["assets"] = dict(pool.map(inspect_asset, context["universe"]))
    if context.get("include_fundamentals", True):
        bulk, failed_bulk = {}, set()
        for name, path in [("protocols", "/protocols"), ("chains", "/v2/chains"),
                           ("fees", "/overview/fees"), ("revenue", "/overview/fees")]:
            params = {"excludeTotalDataChart": "true", "excludeTotalDataChartBreakdown": "true",
                      "dataType": "dailyRevenue" if name == "revenue" else "dailyFees"} if name in {"fees", "revenue"} else None
            payload = attempt(f"defillama/{name}", BASES["defillama"] + path, params)
            if payload is None:
                failed_bulk.add(name)
            bulk[name] = payload.get("protocols", []) if isinstance(payload, dict) else (payload or [])
        for asset in context["universe"]:
            report["assets"][asset["symbol"]]["fundamentals"] = fundamental_profile(
                asset, bulk["protocols"], bulk["chains"], bulk["fees"], bulk["revenue"],
                context.get("quality_policy", {}).get("defillama_snapshot_absences", {}).get(asset["symbol"], {}))
            for name, value in report["assets"][asset["symbol"]]["fundamentals"].items():
                source = ("chains" if asset["chain_name"] else "protocols") if name == "tvl_usd" else name.split("_")[0]
                if source in failed_bulk and value["status"] != "not_configured":
                    value.update(status="source_error", value=None, is_complete=False,
                                 observed_partial_sum=None, reason=f"Failed DefiLlama {source} request; inspect errors")
    assets = list(report["assets"].values())
    report["summary"] = {
        "symbols": len(assets),
        "candle_status_counts": dict(Counter(v["status"] for a in assets for v in a["candles"].values())),
        "fundamental_status_counts": dict(Counter(v["status"] for a in assets for v in a["fundamentals"].values())),
        "cross_exchange_pairs": sum(a["cross_exchange"]["matched_bars"] for a in assets),
        "cross_exchange_over_threshold": sum(a["cross_exchange"]["over_threshold"] for a in assets),
        "rollup_mismatched_days": sum(a["hourly_daily"]["mismatched_days"] for a in assets),
        "http_or_parse_errors": len(report["errors"]),
    }
    report["assessment"] = "review_required" if (report["errors"]
        or any(v["status"] not in {"ok", "not_configured"} for a in assets for group in ["candles", "fundamentals"] for v in a[group].values())
        or report["summary"]["cross_exchange_over_threshold"] or report["summary"]["rollup_mismatched_days"]) else "sample_checks_passed"
    report["errors"].sort(key=lambda r: (r["request"], r["reason"]))
    return report


def write_report(folder, report, filename):
    (folder / f"{filename}.json").write_text(json_text(report) + "\n", encoding="utf-8")
    lines = ["# API source quality probe", "", f"As of UTC: {report['as_of']}", "",
             f"Assessment: **{report['assessment']}**", "", "```json", json_text(report["summary"]), "```", "",
             "| Asset | Binance 1h | Binance 1d | OKX 1d | Max close difference % | TVL | Fees 24h | Revenue 24h |",
             "|---|---|---|---|---|---|---|---|"]
    for symbol, a in report["assets"].items():
        lines.append("| " + " | ".join([symbol, *[a["candles"][k]["status"] for k in ["binance_1h", "binance_1d", "okx_1d"]],
                     a["cross_exchange"]["max_close_diff_pct"], *[a["fundamentals"][k]["status"] for k in ["tvl_usd", "fees_24h_usd", "revenue_24h_usd"]]]) + " |")
    lines.extend(["", "Missing mappings and null metrics require review. A zero is preserved as zero.",
                  "DefiLlama bulk values are retrieval-time snapshots, not point-in-time historical fundamentals.",
                  "Raw files preserve HTTP-decoded body bytes with SHA-256; this is an isolated discovery archive.",
                  "This probe does not demonstrate Bronze merge or durable watermark correctness.", ""])
    (folder / f"{filename}.md").write_text("\n".join(lines), encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="Use all active assets; default is config smoke set")
    parser.add_argument("--symbols", help="Comma-separated seed symbols")
    parser.add_argument("--as-of", help="UTC cutoff, e.g. 2026-12-02T09:00:00Z")
    parser.add_argument("--output", type=Path, help="New output directory; refuses an existing path")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replay", type=Path, help="Verify an existing report using its archived inputs, offline")
    mode.add_argument("--reassess", type=Path, help="Apply current seed/policy to an archive, write a new report offline")
    args = parser.parse_args(argv)
    if args.replay:
        folder = args.replay
        context = json.loads((folder / "run.json").read_text(encoding="utf-8"))
        if json.loads((folder / "report.json").read_text(encoding="utf-8")).get("report_version") != 2:
            parser.error("Legacy report: use --reassess to preserve its original measurements")
        report = probe(ReplayCapture(Path(context.get("source_archive", folder))), context)
        write_report(folder, report, "report-replay")
        original = json.loads((folder / "report.json").read_text(encoding="utf-8"))
        if json.loads(json_text(report)) != original:
            raise ValueError("replay differs from original assessment; inspect report-replay.json")
        print("PASS replay equals original report, no HTTP client created", flush=True)
        return 0
    config = yaml.safe_load((ROOT / "config/pipeline.yaml").read_text(encoding="utf-8"))
    seed = ROOT / config["universe"]["seed_file"]
    with seed.open(encoding="utf-8", newline="") as handle:
        universe = [a for a in csv.DictReader(handle) if a["is_active"] == "true"]
    selected = set(args.symbols.split(",")) if args.symbols else (set(a["symbol"] for a in universe) if args.all else set(config["universe"]["smoke_symbols"]))
    if missing := selected - {a["symbol"] for a in universe}:
        parser.error(f"Unknown active symbols: {sorted(missing)}")
    now = datetime.fromisoformat(args.as_of.replace("Z", "+00:00")) if args.as_of else datetime.now(UTC)
    if now.utcoffset() is None or now.utcoffset().total_seconds() != 0 or now > datetime.now(UTC):
        parser.error("as-of must be UTC and not in the future")
    end = int(now.timestamp()) // 3600 * HOUR
    daily_end = end // DAY * DAY
    context = {"version": 1, "end": end,
               "universe": [a for a in universe if a["symbol"] in selected],
               "windows": {"1h": [end - config["windows"]["hourly_init_hours"] * HOUR, end],
                           "1d": [daily_end - config["windows"]["daily_init_days"] * DAY, daily_end]},
               "threshold_pct": config["thresholds"]["cross_exchange_max_diff_pct"],
               "seed_sha256": hashlib.sha256(seed.read_bytes()).hexdigest(),
               "created_at": datetime.now(UTC).isoformat(), "config": config}
    context["quality_policy"] = yaml.safe_load((ROOT / "config/source_quality.yaml").read_text(encoding="utf-8"))
    if args.reassess:
        archived = json.loads((args.reassess / "run.json").read_text(encoding="utf-8"))
        context["universe"] = [a for a in universe if a["symbol"] in {x["symbol"] for x in archived["universe"]}]
        for asset, original in zip(context["universe"], archived["universe"], strict=True):
            if any(asset[k] != original[k] for k in ["symbol", "binance_symbol", "okx_inst_id"]):
                parser.error("Reassessment requires unchanged archived instrument identities")
        context |= {"end": archived["end"], "windows": archived["windows"],
                    "source_archive": str(args.reassess.resolve())}
    folder = args.output or ROOT / ".local/api-quality" / (datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6])
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "run.json").write_text(json_text(context) + "\n", encoding="utf-8")
    print("Output", folder.resolve(), "windows", context["windows"], flush=True)
    if args.reassess:
        report = probe(ReplayCapture(args.reassess), context)
    else:
        with httpx.Client(timeout=config["providers"]["request_timeout_seconds"],
                      headers={"Accept-Encoding": "gzip", "User-Agent": "crypto-quantamental-source-probe/1.0"}) as client:
            report = probe(Capture(folder, client, retries=config["providers"]["max_retries"],
                               weight_threshold=config["providers"]["weight_pause_threshold"]), context)
    write_report(folder, report, "report")
    print(json_text(report["summary"]), report["assessment"], flush=True)
    return 2 if report["errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
