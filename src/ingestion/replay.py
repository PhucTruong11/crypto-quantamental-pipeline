"""G3-G4 Selective Replay: dry-run planner, Raw-first idempotent replay and atomic publish."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, date, datetime, timedelta
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path
import uuid

import pyarrow.parquet as pq

from src.common.config import ROOT, PipelineConfig
from src.common.lake_writer import LocalLakeWriter, atomic_write, business_values, json_bytes
from src.common.lock import project_write_lock
from src.ingestion.audit import audit_lake, invalid
from src.ingestion.batch_runner import RawReplayCapture
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA
from src.ingestion.state_store import StateStore, connect
from src.ingestion.validator import fundamental_row, validate_candles

DATASET_META: dict[str, dict[str, object]] = {
    "binance_ohlcv_1h": {
        "source": "binance",
        "key": "binance_1h",
        "step_seconds": 3600,
        "max_window_slots": 168,  # 7 days max without explicit operator override
        "lookback_slots": 3,
        "models": [
            "brz_ohlcv_1h", "stg_ohlcv_1h", "fact_price_1h",
            "feature_orderflow_1h", "asset_baseline_7d", "ops_symbol_freshness",
        ],
        "serving_scopes": ["hourly", "ops"],
    },
    "binance_ohlcv_1d": {
        "source": "binance",
        "key": "binance_1d",
        "step_seconds": 86400,
        "max_window_slots": 90,
        "lookback_slots": 5,
        "models": [
            "brz_ohlcv_1d", "stg_ohlcv_1d", "fact_price_daily", "feature_technical_daily",
            "fact_sector_correlation", "screener_score", "insight_sector",
            "fact_sector_corr_matrix", "ops_symbol_freshness",
        ],
        "serving_scopes": ["daily", "ops"],
    },
    "okx_ohlcv_1d": {
        "source": "okx",
        "key": "okx_1d",
        "step_seconds": 86400,
        "max_window_slots": 90,
        "lookback_slots": 5,
        "models": [
            "brz_okx_ohlcv_1d", "stg_okx_ohlcv_1d", "fact_price_daily", "ops_symbol_freshness",
        ],
        "serving_scopes": ["daily", "ops"],
    },
    "defillama_daily": {
        "source": "defillama",
        "key": "defillama",
        "step_seconds": 86400,
        "max_window_slots": 90,
        "lookback_slots": 1,
        "models": [
            "brz_defillama_daily", "stg_protocol_fundamental", "fact_protocol_fundamental",
            "screener_score", "insight_sector", "ops_symbol_freshness",
        ],
        "serving_scopes": ["daily", "ops"],
    },
}

SOURCE_DATASETS: dict[str, list[str]] = {
    "binance": ["binance_ohlcv_1h", "binance_ohlcv_1d"],
    "okx": ["okx_ohlcv_1d"],
    "defillama": ["defillama_daily"],
}

VALID_LAYERS = ("raw-to-bronze", "bronze-to-gold", "all")


def _require_utc(ts: datetime, label: str) -> datetime:
    if ts.utcoffset() is None or ts.utcoffset().total_seconds() != 0 or ts.microsecond:
        raise ValueError(f"{label} must be an explicit UTC timestamp without microseconds")
    return ts.astimezone(UTC)


def resolve_datasets(source: str | None, dataset: str | None) -> list[str]:
    if dataset:
        if dataset not in DATASET_META:
            raise ValueError(f"Unsupported dataset: {dataset}")
        if source and DATASET_META[dataset]["source"] != source:
            raise ValueError(f"Dataset {dataset} does not belong to source {source}")
        return [dataset]
    if source:
        if source not in SOURCE_DATASETS:
            raise ValueError(f"Unsupported source: {source}")
        return list(SOURCE_DATASETS[source])
    raise ValueError("Specify --dataset or --source")


def validate_replay_window(
    dataset: str,
    start: datetime,
    end: datetime,
    *,
    allow_large_window: bool = False,
    now: datetime | None = None,
) -> list[datetime]:
    meta = DATASET_META[dataset]
    step = int(meta["step_seconds"])
    start_u = _require_utc(start, "start")
    end_u = _require_utc(end, "end")
    ref_now = _require_utc(now, "now") if now is not None else datetime.now(UTC).replace(microsecond=0)
    if int(start_u.timestamp()) % step or int(end_u.timestamp()) % step:
        raise ValueError(f"Replay bounds for {dataset} must align to {step}s UTC boundaries")
    if start_u >= end_u:
        raise ValueError("Replay window [start, end) must be nonempty")
    if end_u > ref_now:
        raise ValueError("Replay window end cannot be in the future")
    slot_count = int((end_u - start_u).total_seconds()) // step
    max_slots = int(meta["max_window_slots"])
    if not allow_large_window and slot_count > max_slots:
        raise ValueError(
            f"Replay window for {dataset} has {slot_count} slots, exceeding approved cap of {max_slots} "
            f"(pass --allow-large-window to override)"
        )
    return [start_u + timedelta(seconds=i * step) for i in range(slot_count)]


def _partition_days(slots: list[datetime]) -> list[str]:
    return sorted({s.date().isoformat() for s in slots})


def _read_bronze_window(lake_root: Path, dataset: str, symbols: set[str], slots: list[datetime]) -> dict[tuple[str, str], dict]:
    """Read existing Bronze rows for (symbols, slots) keyed by (symbol, slot_iso)."""
    slot_set = {s.isoformat() for s in slots}
    slot_dates = {s.date() for s in slots}
    found: dict[tuple[str, str], dict] = {}
    for day in _partition_days(slots):
        part = lake_root / "bronze" / dataset / f"dt={day}" / "part-0.parquet"
        if not part.is_file():
            continue
        for row in pq.ParquetFile(part).read().to_pylist():
            sym = row["symbol"]
            if sym not in symbols:
                continue
            if dataset == "defillama_daily":
                s_dt = row["snapshot_dt"]
                if isinstance(s_dt, date) and s_dt in slot_dates:
                    slot_iso = datetime(s_dt.year, s_dt.month, s_dt.day, tzinfo=UTC).isoformat()
                    found[(sym, slot_iso)] = row
            else:
                bar_ts = row["bar_ts"].astimezone(UTC).isoformat()
                if bar_ts in slot_set:
                    found[(sym, bar_ts)] = row
    return found


def window_checksum(lake_root: Path, dataset: str, symbols: list[str], slots: list[datetime]) -> str:
    """Deterministic SHA-256 over (symbol, slot, business_values) for [start, end)."""
    rows = _read_bronze_window(lake_root, dataset, set(symbols), slots)
    canonical = [
        {"symbol": sym, "slot": slot_iso, "values": business_values(rows[(sym, slot_iso)])}
        for sym, slot_iso in sorted(rows)
    ]
    return hashlib.sha256(json_bytes(canonical)).hexdigest()


def _discover_raw_archives(
    lake_root: Path,
    dataset: str,
    symbols: list[str],
    start: datetime,
    end: datetime,
) -> list[dict[str, object]]:
    """Find archived Raw runs covering any part of [start, end) in chronological order."""
    runs_dir = lake_root / ".runs"
    if not runs_dir.is_dir():
        return []
    meta = DATASET_META[dataset]
    ds_key = str(meta["key"])
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)
    matched: list[dict[str, object]] = []
    for folder in sorted(runs_dir.iterdir()):
        ctx_path = folder / "context.json"
        man_path = folder / "manifest.jsonl"
        src_path = folder / "source-report.json"
        if not (folder.is_dir() and ctx_path.is_file() and man_path.is_file() and src_path.is_file()):
            continue
        ctx = json.loads(ctx_path.read_text(encoding="utf-8"))
        captured_syms = {a["symbol"] for a in ctx.get("universe", [])}
        overlap_syms = [s for s in symbols if s in captured_syms]
        if not overlap_syms:
            continue
        if dataset == "defillama_daily":
            if not ctx.get("include_fundamentals"):
                continue
            created_str = ctx.get("created_at", "")
            created_dt = datetime.fromisoformat(created_str).astimezone(UTC) if created_str else None
            if created_dt is None:
                continue
            snap_dt = datetime(created_dt.year, created_dt.month, created_dt.day, tzinfo=UTC)
            if not (start <= snap_dt < end):
                continue
            matched.append({"run_id": folder.name, "folder": folder, "created_at": created_str, "symbols": overlap_syms})
        else:
            if ds_key not in ctx.get("datasets", []):
                continue
            asset_windows = ctx.get("asset_windows", {})
            covering_syms = []
            for s in overlap_syms:
                bounds = asset_windows.get(s, {}).get(ds_key)
                if bounds and bounds[0] < end_ms and bounds[1] > start_ms:
                    covering_syms.append(s)
            if covering_syms:
                matched.append({
                    "run_id": folder.name,
                    "folder": folder,
                    "created_at": ctx.get("created_at", folder.name),
                    "symbols": covering_syms,
                })
    matched.sort(key=lambda item: (str(item["created_at"]), str(item["run_id"])))
    return matched


def _extract_archive_rows_for_window(
    lake_root: Path,
    archive_folder: Path,
    dataset: str,
    symbols: set[str],
    start: datetime,
    end: datetime,
) -> tuple[list[dict], list[dict]]:
    """Verify a Raw archive and decode ONLY validated rows belonging to (symbols, [start, end))."""
    ctx = json.loads((archive_folder / "context.json").read_text(encoding="utf-8"))
    source_report = json.loads((archive_folder / "source-report.json").read_text(encoding="utf-8"))
    archive = RawReplayCapture(archive_folder, lake_root, ctx.get("universe_version"))
    archive.verify_all()

    meta = DATASET_META[dataset]
    accepted_rows: list[dict] = []
    rejected_rows: list[dict] = []
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)

    if dataset == "defillama_daily":
        bulk, provenance = {}, {}
        for name in ("protocols", "chains", "fees", "revenue"):
            rec = archive.records[f"defillama/{name}"]
            payload = archive.get(rec["label"])
            bulk[name] = payload["protocols"] if isinstance(payload, dict) else payload
            provenance[name] = rec
        for asset in ctx["universe"]:
            if asset["symbol"] not in symbols:
                continue
            row, _ = fundamental_row(asset, bulk, provenance, ctx["quality_policy"])
            snap_dt = datetime(row["snapshot_dt"].year, row["snapshot_dt"].month, row["snapshot_dt"].day, tzinfo=UTC)
            if start <= snap_dt < end:
                accepted_rows.append(row)
        return accepted_rows, rejected_rows

    venue, interval = str(meta["key"]).split("_")
    for asset in ctx["universe"]:
        sym = asset["symbol"]
        if sym not in symbols:
            continue
        source_asset = source_report["assets"][sym]
        source_profile = source_asset["candles"][str(meta["key"])]
        if source_profile["status"] in {"not_configured", "instrument_unavailable", "error"}:
            continue
        instrument = asset["binance_symbol" if venue == "binance" else "okx_inst_id"]
        records = []
        for label in archive.pages[f"{venue}/{instrument}/{interval}"]:
            payload = archive.get(label)
            record = archive.records[label]
            records.extend((row, record) for row in (payload if venue == "binance" else payload["data"]))
        rows, rejected, _ = validate_candles(
            asset, venue, interval, records, start_ms, end_ms,
            source_asset["instruments"][venue].get("listed_at_ms"),
            ctx.get("stale_hours", 3),
        )
        accepted_rows.extend(r for r in rows if start <= r["bar_ts"].astimezone(UTC) < end)
        rejected_rows.extend(rejected)
    return accepted_rows, rejected_rows


def plan_replay(
    cfg: PipelineConfig,
    dataset: str,
    symbols: list[str],
    start: datetime,
    end: datetime,
    *,
    layer: str = "raw-to-bronze",
    allow_large_window: bool = False,
    now: datetime | None = None,
) -> dict[str, object]:
    """Build a read-only G3 dry-run plan showing missing slots, Raw coverage, API gaps and impact."""
    if layer not in VALID_LAYERS:
        raise ValueError(f"Unsupported layer: {layer}")
    active_symbols = {a["symbol"] for a in cfg.universe}
    unknown = sorted(set(symbols) - active_symbols)
    if unknown:
        raise ValueError(f"Unknown symbols not in active universe: {unknown}")
    if not symbols:
        raise ValueError("Replay requires at least one symbol")

    slots = validate_replay_window(dataset, start, end, allow_large_window=allow_large_window, now=now)
    meta = DATASET_META[dataset]
    step = int(meta["step_seconds"])
    lookback_start = slots[0] - timedelta(seconds=int(meta["lookback_slots"]) * step)

    existing = _read_bronze_window(cfg.lake_root, dataset, set(symbols), slots)
    archives = _discover_raw_archives(cfg.lake_root, dataset, symbols, start, end)

    # Probe verified Raw archives to know exact slot coverage without touching Bronze.
    raw_slots_by_symbol: dict[str, set[str]] = {s: set() for s in symbols}
    for item in archives:
        rows, _ = _extract_archive_rows_for_window(cfg.lake_root, item["folder"], dataset, set(item["symbols"]), start, end)
        for row in rows:
            if dataset == "defillama_daily":
                d = row["snapshot_dt"]
                s_iso = datetime(d.year, d.month, d.day, tzinfo=UTC).isoformat()
            else:
                s_iso = row["bar_ts"].astimezone(UTC).isoformat()
            raw_slots_by_symbol[row["symbol"]].add(s_iso)

    per_symbol = {}
    total_missing, total_api_needed = 0, 0
    for sym in sorted(symbols):
        expected_iso = [s.isoformat() for s in slots]
        present_iso = sorted(s for s in expected_iso if (sym, s) in existing)
        missing_iso = [s for s in expected_iso if (sym, s) not in existing]
        raw_covered_iso = sorted(raw_slots_by_symbol[sym])
        api_needed_iso = [s for s in missing_iso if s not in raw_slots_by_symbol[sym]]
        total_missing += len(missing_iso)
        total_api_needed += len(api_needed_iso)
        per_symbol[sym] = {
            "expected_slots": len(expected_iso),
            "present_slots": len(present_iso),
            "missing_slots": missing_iso,
            "raw_covered_slots": len(raw_covered_iso),
            "api_required_slots": api_needed_iso,
        }

    return {
        "source": meta["source"],
        "dataset": dataset,
        "symbols": sorted(symbols),
        "layer": layer,
        "window_start_utc": slots[0].isoformat(),
        "window_end_utc": (slots[-1] + timedelta(seconds=step)).isoformat(),
        "lookback_start_utc": lookback_start.isoformat(),
        "affected_partitions": _partition_days(slots),
        "raw_archives": [a["run_id"] for a in archives],
        "missing_slots_total": total_missing,
        "api_required_slots_total": total_api_needed,
        "requires_api": total_api_needed > 0,
        "affected_models": list(meta["models"]),
        "affected_serving_scopes": list(meta["serving_scopes"]),
        "per_symbol": per_symbol,
    }


def _rebuild(cfg, state, plan):
    """Recompute dependent lookbacks in an isolated catalog, never the scheduled writer's DB."""
    from src.load.wap import publish_scope

    scope = plan["affected_serving_scopes"][0]
    selectors = (["+asset_baseline_7d"] if scope == "hourly" else
                 ["+screener_score", "+insight_sector", "+fact_sector_corr_matrix", "+asset_baseline_7d"])
    complete = all((cfg.lake_root / "bronze" / name).is_dir() for name in DATASET_META)
    if complete:
        selectors.append("+ops_quality_summary")
    folder = cfg.lake_root / "reports"
    folder.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        db = Path(tmp) / "gold.duckdb"
        env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        env.update(DUCKDB_PATH=str(db), DBT_SEND_ANONYMOUS_USAGE_STATS="false")
        subprocess.run([
            "dbt", "build", "--project-dir", str(ROOT / "dbt"), "--profiles-dir", str(ROOT / "dbt"),
            "--target-path", str(Path(tmp) / "target"), "--log-path", str(Path(tmp) / "logs"),
            "--vars", json.dumps({"lake_root": cfg.lake_root.as_posix(),
                                  "as_of_utc": datetime.now(UTC).isoformat()}),
            "--select", *selectors,
        ], check=True, timeout=1800, env=env)
        if plan["layer"] == "bronze-to-gold":
            db.replace(folder / "replay-gold.duckdb")
            return None
        # Use the closed edge of the rebuilt data, never stamp old data with wall-clock time.
        import duckdb
        fact = "fact_price_1h" if scope == "hourly" else "fact_price_daily"
        with duckdb.connect(str(db), read_only=True, config={"threads": 1}) as con:
            con.execute("SET TimeZone='UTC'")
            edge = con.execute(f"SELECT max(close_time) FROM main_gold.{fact}").fetchone()[0]
        if edge is None:
            raise ValueError(f"Empty {fact} after replay")
        if edge.microsecond:
            edge = edge.replace(microsecond=0) + timedelta(seconds=1)
        result = publish_scope(state.connection, db, scope, as_of_utc=edge, state_prefix=cfg.state_prefix,
                               include_ops=complete, replay_symbols=plan["symbols"])
        return (result.get("published", {}).get(scope, {}).get("release_id")
                or result.get("already_published", {}).get(scope)
                or result.get("releases", {}).get(scope))


def execute_replay(
    cfg: PipelineConfig,
    state: StateStore | None,
    dataset: str,
    symbols: list[str],
    start: datetime,
    end: datetime,
    *,
    layer: str = "raw-to-bronze",
    dry_run: bool = False,
    allow_large_window: bool = False,
    transform_fn=None,
    publish_fn=None,
    now: datetime | None = None,
) -> dict[str, object]:
    """Execute a bounded, idempotent, single-writer G4 selective replay."""
    plan = plan_replay(
        cfg, dataset, symbols, start, end,
        layer=layer, allow_large_window=allow_large_window, now=now,
    )
    replay_id = "replay-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
    if dry_run:
        return {"replay_id": replay_id, "dry_run": True, "status": "planned", "plan": plan}

    if state is None:
        raise ValueError("Non-dry-run replay requires a StateStore for writer lock and audit trail")

    slots = validate_replay_window(dataset, start, end, allow_large_window=allow_large_window, now=now)
    meta = DATASET_META[dataset]
    schema = DEFILLAMA_ARROW_SCHEMA if dataset == "defillama_daily" else CANDLE_ARROW_SCHEMA
    keys = ("symbol", "snapshot_dt") if dataset == "defillama_daily" else ("symbol", "venue", "interval", "bar_ts")

    if plan["requires_api"] or (layer == "bronze-to-gold" and plan["missing_slots_total"]):
        raise ValueError("Requested slots missing from Bronze and Raw")
    if layer == "all" and transform_fn is not None and publish_fn is None:
        raise ValueError("Full replay requires a publisher")
    started_at = datetime.now(UTC)
    append_event = getattr(state, "append_task_event", None)
    record_replay = getattr(state, "record_replay_run", None)

    with project_write_lock(cfg.lake_root):
        state.acquire(cfg.lake_root)
        try:
            if record_replay is not None:
                record_replay(
                    replay_id=replay_id, source=str(meta["source"]), dataset=dataset,
                    symbols=sorted(symbols), window_start_utc=start.astimezone(UTC),
                    window_end_utc=end.astimezone(UTC), layer=layer, dry_run=False,
                    status="running", plan=plan,
                )

            wm_before = {s: state.get_watermark(s, dataset) for s in sorted(symbols)}
            if append_event is not None:
                for sym in sorted(symbols):
                    append_event(
                        run_id=replay_id, source=str(meta["source"]), dataset=dataset, symbol=sym,
                        status="running", window_start_utc=start.astimezone(UTC),
                        window_end_utc=end.astimezone(UTC), started_at=started_at,
                        watermark_before=wm_before[sym],
                        manifest_ref=",".join(f".runs/{r}/manifest.jsonl" for r in plan["raw_archives"]) or None,
                    )

            merge_summary: dict[str, Counter] = {s: Counter() for s in sorted(symbols)}
            rows_received_by_sym: Counter = Counter()
            rows_rejected_by_sym: Counter = Counter()
            latest_by_sym: dict[str, datetime] = {}

            if layer in {"raw-to-bronze", "all"}:
                writer = LocalLakeWriter(cfg.lake_root)
                archives = _discover_raw_archives(cfg.lake_root, dataset, symbols, start, end)
                # Replay archives chronologically so newer receipt_at wins cleanly while older revisions skip.
                for item in archives:
                    rows, rejected = _extract_archive_rows_for_window(
                        cfg.lake_root, item["folder"], dataset, set(item["symbols"]), start, end
                    )
                    by_day: dict[str, list[dict]] = {}
                    for r in rows:
                        rows_received_by_sym[r["symbol"]] += 1
                        slot_ts = (
                            datetime(r["snapshot_dt"].year, r["snapshot_dt"].month, r["snapshot_dt"].day, tzinfo=UTC)
                            if dataset == "defillama_daily"
                            else r["bar_ts"].astimezone(UTC)
                        )
                        if r["symbol"] not in latest_by_sym or slot_ts > latest_by_sym[r["symbol"]]:
                            latest_by_sym[r["symbol"]] = slot_ts
                        day = str(r["snapshot_dt"] if dataset == "defillama_daily" else r["bar_ts"].date())
                        by_day.setdefault(day, []).append(r)
                    for rej in rejected:
                        sym_r = rej.get("symbol")
                        if sym_r in rows_rejected_by_sym or sym_r in symbols:
                            rows_rejected_by_sym[sym_r] += 1
                    if rejected:
                        writer.quarantine(dataset, f"{replay_id}-{item['run_id']}", rejected)
                    for day, day_rows in sorted(by_day.items()):
                        stats = writer.merge(dataset, day, day_rows, schema, keys)
                        for sym, counts in stats["by_symbol"].items():
                            if sym in merge_summary:
                                merge_summary[sym].update(counts)

                audit = audit_lake(cfg.lake_root, reuse=True)
                if dataset in audit and invalid(audit[dataset]):
                    raise RuntimeError(f"Bronze audit failed after selective replay of {dataset}")

            if layer in {"all", "bronze-to-gold"}:
                actual = _read_bronze_window(cfg.lake_root, dataset, set(symbols), slots)
                if len(actual) != len(set(symbols)) * len(slots) or sum(rows_rejected_by_sym.values()):
                    raise ValueError("Incomplete or rejected replay window")

            checksum = window_checksum(cfg.lake_root, dataset, sorted(symbols), slots)
            release_id = None
            if layer in {"bronze-to-gold", "all"}:
                if transform_fn is not None:
                    transform_fn(plan)
                if transform_fn is None and (layer == "bronze-to-gold" or publish_fn is None):
                    release_id = _rebuild(cfg, state, plan)
                elif layer == "all":
                    release_id = publish_fn(plan)
                if layer == "all" and not release_id:
                    raise RuntimeError("Missing confirmed Serving release")

            # Update watermarks monotonically (GREATEST prevents watermark regression!) and emit terminal events.
            wm_after = {}
            finished_at = datetime.now(UTC)
            dur_ms = max(0, int((finished_at - started_at).total_seconds() * 1000))
            for sym in sorted(symbols):
                counts = merge_summary[sym]
                written = int(counts["inserted"] + counts["changed"] + counts["metadata_refreshed"])
                # A replayed slot is not evidence of continuity across other open gaps.
                latest = latest_by_sym.get(sym)
                if latest is not None and hasattr(state, "earliest_open_gap") and state.earliest_open_gap(sym, dataset):
                    latest = None
                state.record(
                    replay_id, sym, dataset, "ok", written,
                    {"replay": True, "layer": layer, "merge_counts": dict(counts),
                     "window": [plan["window_start_utc"], plan["window_end_utc"]]},
                    latest,
                )
                wm_after[sym] = state.get_watermark(sym, dataset)
                if append_event is not None:
                    append_event(
                        run_id=replay_id, source=str(meta["source"]), dataset=dataset, symbol=sym,
                        status="success", window_start_utc=start.astimezone(UTC),
                        window_end_utc=end.astimezone(UTC), started_at=started_at,
                        finished_at=finished_at, duration_ms=dur_ms,
                        rows_received=int(rows_received_by_sym[sym]),
                        rows_written=written, rows_rejected=int(rows_rejected_by_sym[sym]),
                        watermark_before=wm_before[sym], watermark_after=wm_after[sym],
                        manifest_ref=",".join(f".runs/{r}/manifest.jsonl" for r in plan["raw_archives"]) or None,
                    )

            if release_id and hasattr(state, "link_release"):
                state.link_release(replay_id, str(release_id))

            result = {
                "replay_id": replay_id,
                "dry_run": False,
                "status": "completed",
                "window_checksum_sha256": checksum,
                "release_id": release_id,
                "watermarks_before": {k: (v.isoformat() if v else None) for k, v in wm_before.items()},
                "watermarks_after": {k: (v.isoformat() if v else None) for k, v in wm_after.items()},
                "merge_counts": {k: dict(v) for k, v in merge_summary.items()},
                "plan": plan,
            }
            if record_replay is not None:
                record_replay(
                    replay_id=replay_id, source=str(meta["source"]), dataset=dataset,
                    symbols=sorted(symbols), window_start_utc=start.astimezone(UTC),
                    window_end_utc=end.astimezone(UTC), layer=layer, dry_run=False,
                    status="completed", plan=plan, result=result,
                    window_checksum_sha256=checksum, release_id=release_id,
                )
            atomic_write(cfg.lake_root / "reports" / f"{replay_id}.json", json_bytes(result))
            return result
        except Exception as exc:
            if append_event is not None:
                now_fail = datetime.now(UTC)
                dur_ms = max(0, int((now_fail - started_at).total_seconds() * 1000))
                for sym in sorted(symbols):
                    append_event(
                        run_id=replay_id, source=str(meta["source"]), dataset=dataset, symbol=sym,
                        status="failed", window_start_utc=start.astimezone(UTC),
                        window_end_utc=end.astimezone(UTC), started_at=started_at,
                        finished_at=now_fail, duration_ms=dur_ms,
                        error_code=type(exc).__name__, error_reason=str(exc),
                    )
            if record_replay is not None:
                record_replay(
                    replay_id=replay_id, source=str(meta["source"]), dataset=dataset,
                    symbols=sorted(symbols), window_start_utc=start.astimezone(UTC),
                    window_end_utc=end.astimezone(UTC), layer=layer, dry_run=False,
                    status="failed", plan=plan, result={"error": str(exc)},
                )
            raise
        finally:
            state.release()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=sorted(SOURCE_DATASETS))
    parser.add_argument("--dataset", choices=sorted(DATASET_META))
    parser.add_argument("--symbols", required=True, help="Comma-separated active universe symbols (e.g. BTC or TAO)")
    parser.add_argument("--from", dest="start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--to", dest="end", required=True, type=datetime.fromisoformat)
    parser.add_argument("--layer", choices=VALID_LAYERS, default="raw-to-bronze")
    parser.add_argument("--lake-uri")
    parser.add_argument("--state-table-prefix", default="")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--allow-large-window", action="store_true")
    args = parser.parse_args(argv)

    datasets = resolve_datasets(args.source, args.dataset)
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    cfg = PipelineConfig.load(",".join(symbols), args.lake_uri, args.state_table_prefix)

    outputs = []
    if args.dry_run:
        for ds in datasets:
            outputs.append(execute_replay(
                cfg, None, ds, symbols, args.start, args.end,
                layer=args.layer, dry_run=True, allow_large_window=args.allow_large_window,
            ))
    else:
        with connect("owner") as connection:
            store = StateStore(connection, cfg.state_prefix)
            for ds in datasets:
                outputs.append(execute_replay(
                    cfg, store, ds, symbols, args.start, args.end,
                    layer=args.layer, dry_run=False, allow_large_window=args.allow_large_window,
                ))
    print(json.dumps(outputs[0] if len(outputs) == 1 else outputs, default=str, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
