"""Capture -> exact Raw -> validated Bronze -> committed project state."""
import json
import uuid
from collections import Counter
from datetime import UTC, datetime
from decimal import getcontext

import httpx

from src.common.lake_writer import LocalLakeWriter, atomic_write, json_bytes
from src.common.lock import project_write_lock
from src.common.logging import log_event
from src.common.rate_limit import request_hook
from src.ingestion.audit import audit_lake
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA
from src.ingestion.validator import fundamental_row, validate_candles
from src.ingestion.universe import build_snapshot, context_snapshot, save_snapshot
from src.providers.market import DAY, HOUR, Capture, ReplayCapture, decode_payload, probe

DATASETS = {"binance_1h": "binance_ohlcv_1h", "binance_1d": "binance_ohlcv_1d", "okx_1d": "okx_ohlcv_1d"}


class InjectedFault(RuntimeError):
    pass


class RawReplayCapture(ReplayCapture):
    def __init__(self, folder, source_root, universe_version=None):
        super().__init__(folder)
        self.source_root = source_root
        self.universe_version = universe_version
        self.manifest = [json.loads(line) for line in (folder / "manifest.jsonl").read_text().splitlines()]

    def verify(self, record):
        path = (self.source_root / record["business_raw_file"]).resolve()
        if not path.is_relative_to((self.source_root / "raw").resolve()):
            raise ValueError("Raw reference escapes source lake")
        metadata, body = LocalLakeWriter.read_raw(path)
        if metadata["body_sha256"] != record["body_sha256"] or metadata["received_at"] != record["received_at"]:
            raise ValueError("Raw manifest provenance mismatch")
        if metadata.get("universe_version") != record.get("universe_version") or (
            self.universe_version is not None and record.get("universe_version") != self.universe_version
        ):
            raise ValueError("Raw universe version mismatch")
        return body

    def get(self, label, url, params=None):
        record = self.records[label]
        body = self.verify(record)
        if record["status"] != 200:
            raise ValueError("Archived request failed")
        return decode_payload(body, record["url"])


def make_context(cfg, state, job, end, start=None, dataset=None):
    getcontext().prec = 76
    if end.utcoffset() is None or end.utcoffset().total_seconds() or end > datetime.now(UTC):
        raise ValueError("Cutoff must be UTC and not in the future")
    cutoff = int(end.timestamp()) // 3600 * HOUR
    values = cfg.values
    windows = {"1h": [cutoff - values["windows"]["hourly_init_hours"] * HOUR, cutoff],
               "1d": [cutoff // DAY * DAY - values["windows"]["daily_init_days"] * DAY, cutoff // DAY * DAY]}
    selected = {"all": list(DATASETS), "hourly": ["binance_1h"], "daily": ["binance_1d", "okx_1d"],
                "backfill": [dataset]}[job]
    if any(k not in DATASETS for k in selected):
        raise ValueError("Unknown backfill dataset")
    by_asset = {}
    for asset in cfg.universe:
        own = {}
        for key in selected:
            interval = "1h" if key.endswith("1h") else "1d"
            own[key] = windows[interval].copy()
            step = HOUR if interval == "1h" else DAY
            watermark = state.get_watermark(asset["symbol"], DATASETS[key])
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
    return {"end": cutoff, "windows": windows, "asset_windows": by_asset, "universe": cfg.universe,
            "universe_snapshot": snapshot, "universe_version": snapshot["version"],
            "datasets": selected, "include_fundamentals": job in {"all", "daily"},
            "threshold_pct": values["thresholds"]["cross_exchange_max_diff_pct"],
            "quality_policy": cfg.quality_policy, "max_workers": values["providers"]["max_workers"],
            "decimal_precision": 76, "created_at": datetime.now(UTC).isoformat(), "job": job}


def publish(cfg, state, archive, context, source_report, run_id, fault=None):
    writer = LocalLakeWriter(cfg.lake_root)
    report = {"run_id": run_id, "status": "running", "source_quality": source_report["summary"],
              "assessment": source_report["assessment"], "tasks": [], "errors": [], "windows": context["windows"],
              "asset_windows": context["asset_windows"], "raw_checksums_verified": 0}
    report |= {"universe_version": context_snapshot(context)["version"],
               "universe_selection": context.get("universe_selection"),
               "legacy_universe_context": "universe_snapshot" not in context}
    for record in archive.manifest:
        archive.verify(record)
        report["raw_checksums_verified"] += 1

    pending, groups = [], {}

    def stage_rows(asset, dataset, rows, schema, keys, profile, status):
        symbol = asset["symbol"]
        before = state.get_watermark(symbol, dataset)
        days = set()
        for row in rows:
            day = str(row["bar_ts"].date() if "bar_ts" in row else row["snapshot_dt"])
            days.add(day)
            group = groups.setdefault((dataset, day), {"rows": [], "schema": schema, "keys": keys})
            group["rows"].append(row)
        latest = max((r["bar_ts"] if "bar_ts" in r else datetime.combine(r["snapshot_dt"], datetime.min.time(), tzinfo=UTC)
                      for r in rows), default=None)
        task = {"symbol": symbol, "dataset": dataset, "status": status, "rows": len(rows),
                "watermark_before": before, "partitions": len(days), "profile": profile}
        pending.append((task, latest))

    bulk, provenance = {}, {}
    if context["include_fundamentals"]:
        for name in ["protocols", "chains", "fees", "revenue"]:
            try:
                record = archive.records[f"defillama/{name}"]
                payload = archive.get(record["label"], record["url"])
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
                    if source_profile["status"] == "instrument_unavailable" and info["status"] not in {"TRADING", "live", None}:
                        status = "stale"
                    stage_rows(asset, dataset, [], CANDLE_ARROW_SCHEMA, (), source_profile, status)
                    continue
                instrument = asset["binance_symbol" if venue == "binance" else "okx_inst_id"]
                records = []
                for label, record in archive.records.items():
                    if label.startswith(f"{venue}/{instrument}/{interval}/"):
                        payload = archive.get(label, record["url"])
                        records.extend((row, record) for row in (payload if venue == "binance" else payload["data"]))
                own = context["asset_windows"][symbol]
                start, end = own[key] if key in own else own[interval]
                rows, rejected, profile = validate_candles(asset, venue, interval, records, start, end,
                    source_asset["instruments"][venue].get("listed_at_ms"))
                writer.quarantine(dataset, f"{run_id}-{symbol}", rejected)
                stage_rows(asset, dataset, rows, CANDLE_ARROW_SCHEMA, ("symbol", "venue", "interval", "bar_ts"), profile, profile["publication_status"])
            except InjectedFault:
                raise
            except Exception as exc:
                report["errors"].append({"symbol": symbol, "dataset": dataset, "reason": str(exc)})
                state.record(run_id, symbol, dataset, "error", 0, {"reason": str(exc)})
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
                state.record(run_id, symbol, "defillama_daily", "error", 0, {"reason": str(exc)})
    failed_datasets = set()
    report["partition_merges"] = {}
    for (dataset, day), group in sorted(groups.items()):
        if dataset in failed_datasets:
            continue
        if fault == "before_bronze":
            raise InjectedFault("before_bronze")
        try:
            stats = writer.merge(dataset, day, group["rows"], group["schema"], group["keys"])
            report["partition_merges"].setdefault(dataset, []).append({"dt": day, **stats})
        except Exception as exc:
            failed_datasets.add(dataset)
            report["errors"].append({"dataset": dataset, "partition": day, "reason": str(exc)})
    if fault == "before_commit":
        raise InjectedFault("before_commit")
    for task, latest in pending:
        symbol, dataset = task["symbol"], task["dataset"]
        if dataset in failed_datasets:
            task["status"] = "error"
        try:
            state.record(run_id, symbol, dataset, task["status"], task["rows"], task["profile"], latest if task["status"] == "ok" else None)
            task["watermark_after"] = state.get_watermark(symbol, dataset)
        except Exception as exc:
            task["status"] = "error"
            report["errors"].append({"symbol": symbol, "dataset": dataset, "reason": str(exc)})
        report["tasks"].append(task)
        log_event("dataset_finished", run_id=run_id, symbol=symbol, dataset=dataset, status=task["status"], rows=task["rows"])
    report["task_status_counts"] = dict(Counter(t["status"] for t in report["tasks"]))
    expected = len(context["universe"]) * (len(context["datasets"]) + int(context["include_fundamentals"]))
    configured = expected - report["task_status_counts"].get("not_configured", 0)
    report["configured_success_pct"] = 100 * sum(t["status"] in {"ok", "empty"} for t in report["tasks"]) / configured if configured else 100
    report["completeness_gate_passed"] = report["configured_success_pct"] >= cfg.values["thresholds"]["tick_min_symbols_pct"]
    report["audit"] = audit_lake(cfg.lake_root)
    invalid_tasks = any(t["status"] not in {"ok", "not_configured", "empty"} for t in report["tasks"])
    audit_failed = any(a["duplicate_keys"] or a["wrong_partitions"] for a in report["audit"].values())
    report["status"] = "partial" if report["errors"] or invalid_tasks or audit_failed else "completed"
    return report


def run(cfg, state, job="all", end=None, start=None, dataset=None, replay_run=None, source_root=None,
        client=None, fault=None, replay_symbols=None):
    getcontext().prec = 76
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:10]
    with project_write_lock(cfg.lake_root):
        state.acquire(cfg.lake_root)
        try:
            state.begin(run_id)
            if replay_run:
                context = json.loads((replay_run / "context.json").read_text())
                snapshot = context_snapshot(context)
                source_report = json.loads((replay_run / "source-report.json").read_text())
                if replay_symbols:
                    selected = set(replay_symbols.split(","))
                    if selected - {a["symbol"] for a in context["universe"]}:
                        raise ValueError("Replay symbol was not captured by this run")
                    context["universe"] = [a for a in context["universe"] if a["symbol"] in selected]
                source_root = source_root or replay_run.parents[1]
                archive = RawReplayCapture(replay_run, source_root, context.get("universe_version"))
            else:
                context = make_context(cfg, state, job, end or datetime.now(UTC), start, dataset)
                snapshot = context_snapshot(context)
                context["universe_snapshot_path"] = save_snapshot(cfg.lake_root, snapshot)
                context["universe_selection"] = state.activate_universe(snapshot, run_id)
                folder = cfg.lake_root / ".runs" / run_id
                folder.mkdir(parents=True)
                atomic_write(folder / "context.json", json_bytes(context))
                owned_client = client is None
                client = client or httpx.Client(timeout=cfg.values["providers"]["request_timeout_seconds"],
                    headers={"Accept-Encoding": "gzip", "User-Agent": "crypto-quantamental-ingestion/1"},
                    event_hooks={"request": [request_hook(cfg.values["providers"]["rate_limit_weight_per_min"])]})
                try:
                    source_report = probe(Capture(folder, client, retries=cfg.values["providers"]["max_retries"],
                        pause=0, writer=LocalLakeWriter(cfg.lake_root), universe_version=snapshot["version"]), context)
                finally:
                    if owned_client:
                        client.close()
                atomic_write(folder / "source-report.json", json_bytes(source_report))
                replay_run, source_root = folder, cfg.lake_root
                archive = RawReplayCapture(folder, cfg.lake_root, snapshot["version"])
            report = publish(cfg, state, archive, context, source_report, run_id, fault)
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
