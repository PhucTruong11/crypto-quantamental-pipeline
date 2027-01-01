"""Capture -> exact Raw -> validated Bronze -> committed project state."""
import json
import uuid
from collections import Counter, defaultdict
from datetime import UTC, datetime
from decimal import getcontext

import httpx
import pyarrow.parquet as pq

from src.common.lake_writer import LocalLakeWriter, atomic_write, json_bytes
from src.common.lock import project_write_lock
from src.common.logging import log_event
from src.common.rate_limit import request_hook
from src.ingestion.audit import audit_lake, freshness, invalid, read_cache
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA
from src.ingestion.validator import fundamental_row, validate_candles
from src.ingestion.universe import build_snapshot, context_snapshot, save_snapshot
from src.providers.market import BASES, DAY, HOUR, Capture, decode_payload, probe

DATASETS = {"binance_1h": "binance_ohlcv_1h", "binance_1d": "binance_ohlcv_1d", "okx_1d": "okx_ohlcv_1d"}


class InjectedFault(RuntimeError):
    pass


class RawReplayCapture:
    def __init__(self, folder, source_root, universe_version=None):
        self.folder = folder
        self.source_root = source_root
        self.universe_version = universe_version
        self.manifest = [json.loads(line) for line in (folder / "manifest.jsonl").read_text().splitlines()]
        self.records, self.bodies = {}, {}
        self.pages = defaultdict(list)
        for record in self.manifest:
            label = record["label"]
            previous = self.records.get(label)
            if previous and (previous["status"] not in {429, 500, 502, 503, 504}
                             or previous["attempt"] >= record["attempt"] or previous["url"] != record["url"]):
                raise ValueError("Raw provenance: invalid retry sequence")
            self.records[label] = record
        for label in self.records:
            if label.count("/") == 3:
                self.pages[label.rsplit("/", 1)[0]].append(label)

    def verify(self, record):
        path = (self.source_root / record["business_raw_file"]).resolve()
        if not path.is_relative_to((self.source_root / "raw").resolve()):
            raise ValueError("Raw reference escapes source lake")
        metadata, body = LocalLakeWriter.read_raw(path)
        if (metadata != {k: v for k, v in record.items() if k != "business_raw_file"}
                or record["run_id"] != self.folder.name or record["decoded_bytes"] != len(body)):
            raise ValueError("Raw manifest provenance mismatch")
        if self.universe_version is not None and record.get("universe_version") != self.universe_version:
            raise ValueError("Raw universe version mismatch")
        check_source(record["label"], record["url"])
        return body

    def verify_all(self):
        # Validate every attempt before any publication. Avoid retaining exchange metadata.
        budget = 32 * 1024 * 1024
        for record in self.manifest:
            body = self.verify(record)
            label = record["label"]
            if record["status"] == 200 and len(body) <= budget and (
                    label.count("/") == 3 or label.startswith("defillama/")):
                self.bodies[label] = body
                budget -= len(body)

    def get(self, label):
        record = self.records[label]
        if record["status"] != 200:
            raise ValueError("Archived request failed")
        body = self.bodies.pop(label, None)
        if body is None:
            body = self.verify(record)
        return decode_payload(body, record["url"])


def check_source(label, url):
    endpoint = httpx.URL(url)
    params = endpoint.params
    paths = {"binance/exchangeInfo": "/api/v3/exchangeInfo", "okx/instruments": "/api/v5/public/instruments",
             "defillama/protocols": "/protocols", "defillama/chains": "/v2/chains",
             "defillama/fees": "/overview/fees", "defillama/revenue": "/overview/fees"}
    venue = label.split("/")[0]
    path, required = paths.get(label), {}
    if path is None and label.count("/") == 3:
        _, instrument, interval, page = label.split("/")
        if not page.isdigit() or f"{venue}_{interval}" not in DATASETS:
            raise ValueError("Raw provenance: unexpected candle label")
        if venue == "binance":
            path, required = "/api/v3/klines", {"symbol": instrument, "interval": interval, "timeZone": "0"}
        else:
            path, required = "/api/v5/market/history-candles", {"instId": instrument, "bar": "1Dutc"}
    elif label in {"defillama/fees", "defillama/revenue"}:
        required = {"dataType": "dailyRevenue" if label.endswith("revenue") else "dailyFees"}
    elif label == "okx/instruments":
        required = {"instType": "SPOT"}
    if (not path or url.split("?", 1)[0] != BASES[venue] + path
            or any(params.get_list(k) != [v] for k, v in required.items())):
        raise ValueError("Raw provenance: URL does not match source label")


def validate_job(job, end, start, dataset, replay_run, source_root):
    replay = job == "replay-from-raw"
    if replay != bool(replay_run) or (source_root and not replay):
        raise ValueError("Use --replay-run and optional --source-lake only with replay-from-raw")
    if (replay or job == "audit") and end is not None:
        raise ValueError("--to is for capture jobs only")
    if job != "backfill":
        if start is not None or dataset is not None:
            raise ValueError("--from and --dataset require backfill")
        return
    if not (dataset in DATASETS and start and end):
        raise ValueError("Backfill requires --dataset, --from and --to")
    step = HOUR if dataset.endswith("1h") else DAY
    for bound in (start, end):
        if (bound.utcoffset() is None or bound.utcoffset().total_seconds()
                or bound.microsecond or int(bound.timestamp()) * 1000 % step):
            raise ValueError("Backfill bounds must align with UTC intervals")
    if start >= end or end > datetime.now(UTC):
        raise ValueError("Backfill requires a nonempty closed history window")


def _fundamentals_captured_today(cfg, state, today_utc):
    if state is None:
        return False
    today_part = cfg.lake_root / "bronze" / "defillama_daily" / f"dt={today_utc}" / "part-0.parquet"
    if not today_part.is_file():
        return False
    rows = pq.ParquetFile(today_part).read(columns=["symbol", "snapshot_dt"]).to_pylist()
    counts = Counter((r["symbol"], r["snapshot_dt"]) for r in rows)
    today_mark = datetime.combine(today_utc, datetime.min.time(), tzinfo=UTC)
    for asset in cfg.universe:
        if counts[asset["symbol"], today_utc] != 1:
            return False
        wm = state.get_watermark(asset["symbol"], "defillama_daily")
        if wm is None or wm.astimezone(UTC) < today_mark:
            return False
    return True


def make_context(cfg, state, job, end, start=None, dataset=None, *, force_fundamentals=False):
    getcontext().prec = 76
    if end.utcoffset() is None or end.utcoffset().total_seconds() or end > datetime.now(UTC):
        raise ValueError("Cutoff must be UTC and not in the future")
    cutoff = int(end.timestamp()) // 3600 * HOUR
    values = cfg.values
    windows = {"1h": [cutoff - values["windows"]["hourly_init_hours"] * HOUR, cutoff],
               "1d": [cutoff // DAY * DAY - values["windows"]["daily_init_days"] * DAY, cutoff // DAY * DAY]}
    selected = {"all": list(DATASETS), "hourly": ["binance_1h"], "daily": ["binance_1d", "okx_1d"],
                "defillama": [], "backfill": [dataset]}[job]
    if any(k not in DATASETS for k in selected):
        raise ValueError("Unknown backfill dataset")
    by_asset = {}
    for asset in cfg.universe:
        own = {}
        for key in selected:
            interval = "1h" if key.endswith("1h") else "1d"
            own[key] = windows[interval].copy()
            step = HOUR if interval == "1h" else DAY
            get_obs = getattr(state, "get_observed_watermark", None)
            watermark = get_obs(asset["symbol"], DATASETS[key]) if get_obs is not None else state.get_watermark(asset["symbol"], DATASETS[key])
            if start is not None:
                if start.utcoffset() is None or start.utcoffset().total_seconds():
                    raise ValueError("Start must be UTC")
                own[key][0] = int(start.timestamp()) * 1000
            elif watermark is not None:
                lookback = values["windows"]["hourly_lookback_hours"] * HOUR if interval == "1h" else values["windows"]["daily_lookback_days"] * DAY
                own[key][0] = min(int(watermark.timestamp()) * 1000 - lookback, own[key][1] - step)
            if own[key][0] % step or own[key][0] >= own[key][1]:
                raise ValueError("Window must be nonempty and aligned to UTC interval")
        by_asset[asset["symbol"]] = own
    snapshot = cfg.universe_snapshot or build_snapshot(cfg.universe)
    now_utc = datetime.now(UTC)
    today_utc = now_utc.date()
    want_fundamentals = job in {"all", "daily", "defillama"}
    skipped_same_day = (
        job == "daily"
        and not force_fundamentals
        and _fundamentals_captured_today(cfg, state, today_utc)
    )
    return {"end": cutoff, "windows": windows, "asset_windows": by_asset, "universe": cfg.universe,
            "universe_snapshot": snapshot, "universe_version": snapshot["version"],
            "datasets": selected, "include_fundamentals": want_fundamentals and not skipped_same_day,
            "fundamentals_skipped_same_utc_day": str(today_utc) if skipped_same_day else None,
            "threshold_pct": values["thresholds"]["cross_exchange_max_diff_pct"],
            "stale_hours": values["thresholds"]["stale_bar_max_lag_hours"],
            "quality_policy": cfg.quality_policy, "max_workers": values["providers"]["max_workers"],
            "decimal_precision": 76, "created_at": now_utc.isoformat(), "job": job}


def publish(cfg, state, archive, context, source_report, run_id, fault=None, *, track_coverage=False):
    writer = LocalLakeWriter(cfg.lake_root)
    # Ensure the dedicated cleanup bind exists even if this run rejects no rows.
    (cfg.lake_root / "_quarantine").mkdir(exist_ok=True)
    report = {"run_id": run_id, "status": "running", "source_quality": source_report["summary"],
              "assessment": source_report["assessment"], "tasks": [], "errors": [], "windows": context["windows"],
              "asset_windows": context["asset_windows"], "raw_checksums_verified": 0}
    report |= {"universe_version": context_snapshot(context)["version"],
               "universe_selection": context.get("universe_selection"),
               "legacy_universe_context": "universe_snapshot" not in context,
               "fundamentals_skipped_same_utc_day": context.get("fundamentals_skipped_same_utc_day")}
    archive.verify_all()
    report["raw_checksums_verified"] = len(archive.manifest)

    pending, groups = [], {}
    append_event = getattr(state, "append_task_event", None)
    manifest_ref = f".runs/{archive.folder.name}/manifest.jsonl"
    stage_started = datetime.now(UTC)

    def _source_of(dataset_name: str) -> str:
        return dataset_name.split("_", 1)[0]

    def _window_bounds(symbol: str, dataset_name: str) -> tuple[datetime | None, datetime | None]:
        own = context.get("asset_windows", {}).get(symbol, {})
        key = next((k for k, v in DATASETS.items() if v == dataset_name), None)
        bounds = own.get(key) if key else None
        if bounds and len(bounds) == 2:
            return (
                datetime.fromtimestamp(bounds[0] / 1000, tz=UTC),
                datetime.fromtimestamp(bounds[1] / 1000, tz=UTC),
            )
        return None, None

    def stage_rows(asset, dataset, rows, schema, keys, profile, status, rejected_count=0, *, venue=None, interval=None):
        symbol = asset["symbol"]
        before = state.get_watermark(symbol, dataset)
        w_start, w_end = _window_bounds(symbol, dataset)
        days = set()
        for row in rows:
            day = str(row["bar_ts"].date() if "bar_ts" in row else row["snapshot_dt"])
            days.add(day)
            group = groups.setdefault((dataset, day), {"rows": [], "schema": schema, "keys": keys})
            group["rows"].append(row)
        latest = max((r["bar_ts"] if "bar_ts" in r else datetime.combine(r["snapshot_dt"], datetime.min.time(), tzinfo=UTC)
                      for r in rows), default=None)
        observed_ts = sorted(r["bar_ts"] for r in rows if "bar_ts" in r)
        task = {"symbol": symbol, "dataset": dataset, "source": _source_of(dataset),
                "venue": venue or _source_of(dataset), "interval": interval,
                "status": status, "rows": len(rows), "rows_rejected": int(rejected_count),
                "watermark_before": before, "window_start_utc": w_start, "window_end_utc": w_end,
                "started_at": stage_started, "partitions": len(days), "profile": profile,
                "observed_ts": observed_ts}
        if append_event is not None:
            append_event(
                run_id=run_id, source=task["source"], dataset=dataset, symbol=symbol,
                status="running", window_start_utc=w_start, window_end_utc=w_end,
                started_at=stage_started, watermark_before=before, manifest_ref=manifest_ref,
            )
        pending.append((task, latest))

    bulk, provenance = {}, {}
    if context["include_fundamentals"]:
        for name in ["protocols", "chains", "fees", "revenue"]:
            try:
                record = archive.records[f"defillama/{name}"]
                payload = archive.get(record["label"])
                bulk[name] = payload["protocols"] if isinstance(payload, dict) else payload
                provenance[name] = record
            except (ValueError, KeyError):
                pass
    for asset in context["universe"]:
        symbol = asset["symbol"]
        source_asset = source_report["assets"][symbol]
        for key in context["datasets"]:
            venue, interval = key.split("_")
            dataset = DATASETS[key]
            try:
                source_profile = source_asset["candles"][key]
                if source_profile["status"] in {"not_configured", "instrument_unavailable", "error"}:
                    status = "not_configured" if source_profile["status"] == "not_configured" else "error"
                    info = source_asset["instruments"][venue]
                    if source_profile["status"] == "instrument_unavailable":
                        raw_state = str(info.get("status") or "").upper()
                        if raw_state in {"BREAK", "DELISTED", "HALT", "SUSPEND", "PRE_DELISTING"}:
                            status = "delisted"
                        elif info["status"] not in {"TRADING", "live", None}:
                            status = "stale"
                    stage_rows(asset, dataset, [], CANDLE_ARROW_SCHEMA, (), source_profile, status,
                               venue=venue, interval=interval)
                    continue
                instrument = asset["binance_symbol" if venue == "binance" else "okx_inst_id"]
                records = []
                for label in archive.pages[f"{venue}/{instrument}/{interval}"]:
                    payload = archive.get(label)
                    record = archive.records[label]
                    records.extend((row, record) for row in (payload if venue == "binance" else payload["data"]))
                own = context["asset_windows"][symbol]
                start, end = own[key] if key in own else own[interval]
                rows, rejected, profile = validate_candles(asset, venue, interval, records, start, end,
                    source_asset["instruments"][venue].get("listed_at_ms"), context.get("stale_hours", 3))
                writer.quarantine(dataset, f"{run_id}-{symbol}", rejected)
                task_status = "degraded" if (profile.get("is_gap_only") and rows) else profile["publication_status"]
                stage_rows(asset, dataset, rows, CANDLE_ARROW_SCHEMA, ("symbol", "venue", "interval", "bar_ts"),
                           profile, task_status, rejected_count=len(rejected), venue=venue, interval=interval)
            except InjectedFault:
                raise
            except Exception as exc:
                report["errors"].append({"symbol": symbol, "dataset": dataset, "reason": str(exc)})
                stage_rows(asset, dataset, [], CANDLE_ARROW_SCHEMA, (), {"reason": str(exc)}, "error")
        if context["include_fundamentals"]:
            try:
                if len(bulk) != 4:
                    raise ValueError("Required fundamental bulk response failed")
                row, metrics = fundamental_row(asset, bulk, provenance, context["quality_policy"])
                stage_rows(asset, "defillama_daily", [row], DEFILLAMA_ARROW_SCHEMA, ("symbol", "snapshot_dt"), metrics, "ok")
            except InjectedFault:
                raise
            except Exception as exc:
                report["errors"].append({"symbol": symbol, "dataset": "defillama_daily", "reason": str(exc)})
                stage_rows(asset, "defillama_daily", [], DEFILLAMA_ARROW_SCHEMA, (), {"reason": str(exc)}, "error")
    # A lookback may cover only the last few hours of a previously complete day.
    previous = read_cache(cfg.lake_root / ".bronze-audit-v1.json")
    for (dataset, day), group in groups.items():
        partition = f"dt={day}"
        old = previous.get(dataset)
        if not old or partition not in old["files"]:
            continue
        if (cfg.lake_root / "bronze" / dataset / partition / "part-0.parquet").is_file():
            continue
        # A daily snapshot can restore the whole partition with one row per symbol.
        if dataset == "defillama_daily" and old["summary"]["symbols"].keys() <= {r["symbol"] for r in group["rows"]}:
            continue
        raise ValueError(f"Missing audited Bronze partition: {dataset}/{partition}")
    failed_datasets = set()
    report["partition_merges"] = {}
    committed = defaultdict(Counter)
    for (dataset, day), group in sorted(groups.items()):
        if dataset in failed_datasets:
            continue
        if fault == "before_bronze":
            raise InjectedFault("before_bronze")
        try:
            stats = writer.merge(dataset, day, group["rows"], group["schema"], group["keys"])
            for symbol, counts in stats.pop("by_symbol").items():
                committed[symbol, dataset].update(counts)
            report["partition_merges"].setdefault(dataset, []).append({"dt": day, **stats})
        except Exception as exc:
            failed_datasets.add(dataset)
            report["errors"].append({"dataset": dataset, "partition": day, "reason": str(exc)})
    if fault == "before_commit":
        if append_event is not None:
            now_fail = datetime.now(UTC)
            for task, _ in pending:
                dur = int((now_fail - task["started_at"]).total_seconds() * 1000)
                append_event(
                    run_id=run_id, source=task["source"], dataset=task["dataset"], symbol=task["symbol"],
                    status="failed", window_start_utc=task["window_start_utc"], window_end_utc=task["window_end_utc"],
                    started_at=task["started_at"], finished_at=now_fail, duration_ms=max(0, dur),
                    rows_received=task["rows"] + task["rows_rejected"], rows_written=0,
                    rows_rejected=task["rows_rejected"], watermark_before=task["watermark_before"],
                    watermark_after=task["watermark_before"], error_code="INJECTED_FAULT",
                    error_reason="before_commit", manifest_ref=manifest_ref,
                )
        raise InjectedFault("before_commit")
    latest_times = {}
    report["audit_stats"] = {}
    report["audit"] = audit_lake(cfg.lake_root, reuse=True, stats=report["audit_stats"], latest=latest_times)
    report["freshness"] = freshness(latest_times, datetime.now(UTC))
    invalid_datasets = {name for name, summary in report["audit"].items() if invalid(summary)}
    invalid_datasets.update(dataset for dataset, _ in groups if dataset not in report["audit"])
    for dataset in sorted(invalid_datasets):
        report["errors"].append({"dataset": dataset, "reason": "Bronze audit failed"})
    record_gap = getattr(state, "record_gap", None)
    resolve_gap = getattr(state, "resolve_gap", None)
    earliest_open_gap = getattr(state, "earliest_open_gap", None)
    supports_dual_wm = hasattr(state, "get_observed_watermark")

    for task, latest in pending:
        symbol, dataset = task["symbol"], task["dataset"]
        if dataset in failed_datasets or dataset in invalid_datasets:
            task["status"] = "error"
        counts = committed[symbol, dataset]
        task["merge_counts"] = {k: counts[k] for k in ("inserted", "changed", "metadata_refreshed", "skipped")}
        task["rows_written"] = counts["inserted"] + counts["changed"] + counts["metadata_refreshed"]
        task["unmerged"] = task["rows"] - task["rows_written"] - counts["skipped"]
        observed_ts = task.pop("observed_ts", [])
        try:
            detail = task["profile"] | {"rows_accepted": task["rows"], "merge_counts": task["merge_counts"],
                                        "unmerged": task["unmerged"]}
            # Gap Registry sync (R12): record missing bars and resolve recovered ones.
            if task["interval"] and task["status"] in {"ok", "degraded"}:
                if resolve_gap is not None and observed_ts:
                    for bar_dt in observed_ts:
                        resolve_gap(
                            symbol=symbol, venue=task["venue"], interval=task["interval"],
                            bar_ts=bar_dt, reason="recovered_in_batch",
                        )
                if record_gap is not None and task["status"] == "degraded":
                    for iso_ts in task["profile"].get("missing_bar_ts", []):
                        record_gap(
                            symbol=symbol, venue=task["venue"], interval=task["interval"],
                            dataset=dataset, bar_ts=datetime.fromisoformat(iso_ts),
                            reason="missing_candle",
                            detail={"run_id": run_id, "manifest_ref": manifest_ref},
                        )

            if supports_dual_wm and task["status"] in {"ok", "degraded"} and latest is not None:
                open_gap = earliest_open_gap(symbol, dataset) if earliest_open_gap is not None else None
                if open_gap is not None:
                    # R21: While ANY open gap remains, symbol stays DEGRADED and complete_watermark
                    # must NEVER advance past the gap (preserve prior complete_watermark if no bar < open_gap).
                    task["status"] = "degraded"
                    before_gap = [ts for ts in observed_ts if ts < open_gap]
                    complete_wm = max(before_gap) if before_gap else None
                    state.record(
                        run_id, symbol, dataset, "degraded", task["rows_written"], detail,
                        observed_watermark=latest, complete_watermark=complete_wm,
                    )
                else:
                    state.record(
                        run_id, symbol, dataset, task["status"], task["rows_written"], detail,
                        latest, observed_watermark=latest, complete_watermark=latest,
                    )
            else:
                state.record(run_id, symbol, dataset, task["status"], task["rows_written"], detail,
                             latest if task["status"] == "ok" else None)

            task["watermark_after"] = state.get_watermark(symbol, dataset)
            if supports_dual_wm:
                task["observed_watermark_after"] = state.get_observed_watermark(symbol, dataset)
                task["complete_watermark_after"] = state.get_complete_watermark(symbol, dataset)
            if append_event is not None:
                now_done = datetime.now(UTC)
                dur = int((now_done - task["started_at"]).total_seconds() * 1000)
                ev_status = (
                    "skipped" if task["status"] in {"not_configured", "empty", "delisted"}
                    else "failed" if task["status"] in {"error", "stale"}
                    else "partial" if (task["status"] == "degraded" or task["rows_rejected"] > 0)
                    else "success"
                )
                err_reason = task["profile"].get("reason") if isinstance(task["profile"], dict) else None
                if task["status"] == "degraded" and not err_reason:
                    err_reason = f"{task['profile'].get('unexpected_gap_count', 0)} isolated missing bar(s)"
                append_event(
                    run_id=run_id, source=task["source"], dataset=dataset, symbol=symbol,
                    status=ev_status, window_start_utc=task["window_start_utc"],
                    window_end_utc=task["window_end_utc"], started_at=task["started_at"],
                    finished_at=now_done, duration_ms=max(0, dur),
                    rows_received=task["rows"] + task["rows_rejected"],
                    rows_written=task["rows_written"], rows_rejected=task["rows_rejected"],
                    watermark_before=task["watermark_before"], watermark_after=task["watermark_after"],
                    error_code=("GAP_DEGRADED" if task["status"] == "degraded"
                                else task["status"].upper() if ev_status == "failed" else None),
                    error_reason=str(err_reason) if (ev_status in {"failed", "partial"} and err_reason) else None,
                    manifest_ref=manifest_ref,
                )
        except Exception as exc:
            task["status"] = "error"
            report["errors"].append({"symbol": symbol, "dataset": dataset, "reason": str(exc)})
            if append_event is not None:
                now_done = datetime.now(UTC)
                dur = int((now_done - task["started_at"]).total_seconds() * 1000)
                append_event(
                    run_id=run_id, source=task["source"], dataset=dataset, symbol=symbol,
                    status="failed", window_start_utc=task["window_start_utc"],
                    window_end_utc=task["window_end_utc"], started_at=task["started_at"],
                    finished_at=now_done, duration_ms=max(0, dur),
                    rows_received=task["rows"] + task["rows_rejected"],
                    rows_written=0, rows_rejected=task["rows_rejected"],
                    watermark_before=task["watermark_before"], watermark_after=task["watermark_before"],
                    error_code=type(exc).__name__, error_reason=str(exc), manifest_ref=manifest_ref,
                )
        report["tasks"].append(task)
        log_event("dataset_finished", run_id=run_id, symbol=symbol, dataset=dataset, status=task["status"],
                  rows=task["rows"], rows_written=task["rows_written"])
    report["task_status_counts"] = dict(Counter(t["status"] for t in report["tasks"]))
    expected = len(context["universe"]) * (len(context["datasets"]) + int(context["include_fundamentals"]))
    configured = expected - report["task_status_counts"].get("not_configured", 0)
    healthy_tasks = sum(t["status"] in {"ok", "empty"} for t in report["tasks"])
    report["configured_success_pct"] = 100 * healthy_tasks / configured if configured else 100
    min_pct = cfg.values["thresholds"]["tick_min_symbols_pct"]
    report["completeness_gate_passed"] = report["configured_success_pct"] >= min_pct

    degraded_symbols = sorted({t["symbol"] for t in report["tasks"] if t["status"] == "degraded"})
    delisted_symbols = sorted({t["symbol"] for t in report["tasks"] if t["status"] == "delisted"})
    hard_failed_tasks = [
        t for t in report["tasks"]
        if t["status"] not in {"ok", "not_configured", "empty", "degraded", "delisted"}
        or t.get("rows_rejected", 0) > 0
    ]
    # Benchmark-critical guard: BTC missing on daily blocks degraded publish.
    btc_daily_degraded = any(
        t["symbol"] == "BTC" and t["dataset"] == "binance_ohlcv_1d" and t["status"] != "ok"
        for t in report["tasks"]
    )
    report["coverage"] = {
        "healthy_tasks": healthy_tasks,
        "configured_tasks": configured,
        "coverage_pct": round(report["configured_success_pct"], 2),
        "threshold_pct": min_pct,
        "degraded_symbols": degraded_symbols,
        "delisted_symbols": delisted_symbols,
        "failed_symbols": sorted({t["symbol"] for t in hard_failed_tasks}),
    }
    if report["errors"] or hard_failed_tasks or not report["completeness_gate_passed"] or btc_daily_degraded:
        report["health_state"] = "FAILED"
        report["status"] = "partial"
        report["publish_allowed"] = False
    elif degraded_symbols or delisted_symbols:
        report["health_state"] = "DEGRADED"
        report["status"] = "degraded"
        report["publish_allowed"] = True
    else:
        report["health_state"] = "HEALTHY"
        report["status"] = "completed"
        report["publish_allowed"] = True
    sync_health = getattr(state, "sync_ingestion_health", None)
    # Partial backfills and Raw replays refresh gap ages, never the scheduled denominator.
    if sync_health is not None and not track_coverage:
        sync_health()
    elif sync_health is not None:
        sync_health(
            run_id=run_id,
            health_state=report["health_state"],
            coverage_pct=report["coverage"]["coverage_pct"],
            healthy_tasks=healthy_tasks,
            configured_tasks=configured,
        )
    return report


def capture_raw(cfg, context, run_id, client=None):
    snapshot = context_snapshot(context)
    folder = cfg.lake_root / ".runs" / run_id
    folder.mkdir(parents=True)
    atomic_write(folder / "context.json", json_bytes(context))
    owned_client = client is None
    client = client or httpx.Client(timeout=cfg.values["providers"]["request_timeout_seconds"],
        headers={"Accept-Encoding": "gzip", "User-Agent": "crypto-quantamental-ingestion/1"},
        event_hooks={"request": [request_hook(cfg.values["providers"]["rate_limit_weight_per_min"])]})
    try:
        source_report = probe(Capture(folder, client, retries=cfg.values["providers"]["max_retries"],
            pause=0, weight_threshold=cfg.values["providers"]["weight_pause_threshold"],
            writer=LocalLakeWriter(cfg.lake_root), universe_version=snapshot["version"]), context)
    finally:
        if owned_client:
            client.close()
    atomic_write(folder / "source-report.json", json_bytes(source_report))
    return folder, source_report


def run(cfg, state, job="all", end=None, start=None, dataset=None, replay_run=None, source_root=None,
        client=None, fault=None, replay_symbols=None, *, force_fundamentals=False, claim_check=False):
    validate_job(job, end, start, dataset, replay_run, source_root)
    if claim_check:
        from src.ingestion.claim_check import handoff, prepare
        if job not in {"hourly", "daily", "replay-from-raw"} or replay_symbols:
            raise ValueError("P5 requires a whole Hourly or Daily archive")
        if not state.prefix.startswith("p5_"):
            raise ValueError("P5 requires an isolated p5_ state prefix")
    elif fault == "after_state":
        raise ValueError("after_state requires --claim-check")
    getcontext().prec = 76
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:10]
    with project_write_lock(cfg.lake_root):
        marker = cfg.lake_root / ".p5-scope"
        if claim_check:
            if not marker.exists() and not any(p.name != ".writer.lock" for p in cfg.lake_root.iterdir()):
                atomic_write(marker, state.prefix.encode())
            if not marker.exists() or marker.read_text() != state.prefix:
                raise ValueError("P5 requires an empty or matching isolated lake")
        elif marker.exists():
            raise ValueError("Use --claim-check for a P5 lake")
        state.acquire(cfg.lake_root)
        try:
            state.begin(run_id)
            if claim_check:
                prepare(state, replay_run.name if replay_run else run_id)
            if replay_run:
                context = json.loads((replay_run / "context.json").read_text(encoding="utf-8"))
                snapshot = context_snapshot(context)
                source_report = json.loads((replay_run / "source-report.json").read_text(encoding="utf-8"))
                if replay_symbols:
                    selected = set(replay_symbols.split(","))
                    if selected - {a["symbol"] for a in context["universe"]}:
                        raise ValueError("Replay symbol was not captured by this run")
                    context["universe"] = [a for a in context["universe"] if a["symbol"] in selected]
                source_root = source_root or replay_run.parents[1]
                archive = RawReplayCapture(replay_run, source_root, context.get("universe_version"))
            else:
                context = make_context(cfg, state, job, end or datetime.now(UTC), start, dataset,
                                       force_fundamentals=force_fundamentals)
                snapshot = context_snapshot(context)
                context["universe_snapshot_path"] = save_snapshot(cfg.lake_root, snapshot)
                context["universe_selection"] = state.activate_universe(snapshot, run_id)
                folder, source_report = capture_raw(cfg, context, run_id, client)
                replay_run, source_root = folder, cfg.lake_root
                archive = RawReplayCapture(folder, cfg.lake_root, snapshot["version"])
            if claim_check:
                report = handoff(cfg, state, replay_run, source_root, run_id, fault)
            else:
                report = publish(
                    cfg, state, archive, context, source_report, run_id, fault,
                    track_coverage=job in {"hourly", "daily", "all"} and len(cfg.universe) == snapshot["asset_count"],
                )
            report |= {"archive": str(replay_run), "source_root": str(source_root), "replay": job == "replay-from-raw"}
            report["source_api_requests"] = 0 if job == "replay-from-raw" else len(archive.manifest)
            state.finish(run_id, report)
            atomic_write(cfg.lake_root / "reports" / f"{run_id}.json", json_bytes(report))
            return report
        except Exception as exc:
            failure = {"run_id": run_id, "status": "failed", "reason": str(exc)}
            atomic_write(cfg.lake_root / "reports" / f"{run_id}.json", json_bytes(failure))
            state.finish(run_id, failure)
            raise
        finally:
            state.release()
