"""Run a bounded ingestion or verified Raw replay with the scheduler kept off."""
import argparse
import json
from datetime import datetime
from pathlib import Path

from src.common.config import PipelineConfig, lake_path
from src.common.lake_writer import atomic_write, json_bytes
from src.ingestion.audit import audit_lake, invalid, verify_audit
from src.ingestion.batch_runner import run, validate_job
from src.ingestion.state_store import StateStore, connect


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["all", "hourly", "daily", "backfill", "replay-from-raw", "audit"])
    parser.add_argument("--symbols", help="Comma-separated active seed symbols; default is all 50")
    parser.add_argument("--from", dest="start", type=datetime.fromisoformat)
    parser.add_argument("--to", dest="end", type=datetime.fromisoformat)
    parser.add_argument("--lake-uri")
    parser.add_argument("--state-table-prefix", default="")
    parser.add_argument("--dataset", choices=["binance_1h", "binance_1d", "okx_1d"])
    parser.add_argument("--replay-run", type=Path)
    parser.add_argument("--source-lake", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--verify-cache", action="store_true", help="Verify the writer's Bronze audit against every file")
    parser.add_argument("--claim-check", action="store_true", help="P5 Kafka handoff for an isolated p5_ scope")
    parser.add_argument("--inject-fault", choices=["before_bronze", "before_commit", "after_state"])
    parser.add_argument(
        "--force-fundamentals",
        action="store_true",
        help="Re-fetch DefiLlama bulk fundamentals on daily runs even if today's UTC snapshot is already committed.",
    )
    args = parser.parse_args(argv)
    if args.verify_cache and args.job != "audit":
        parser.error("--verify-cache requires audit")
    if args.claim_check and not (args.job in {"hourly", "daily", "replay-from-raw"} and
                                 args.lake_uri and args.state_table_prefix.startswith("p5_")):
        parser.error("--claim-check requires an explicit isolated --lake-uri and p5_ state prefix")
    if args.force_fundamentals and args.job not in {"all", "daily"}:
        parser.error("--force-fundamentals is only supported for 'daily' or 'all' jobs")
    try:
        validate_job(args.job, args.end, args.start, args.dataset, args.replay_run, args.source_lake)
    except ValueError as exc:
        parser.error(str(exc))
    if args.job == "audit" and (args.symbols or args.inject_fault or args.state_table_prefix):
        parser.error("Audit reads all Bronze partitions and has no state or fault injection")
    archived = json.loads((args.replay_run / "context.json").read_text())["universe"] if args.job == "replay-from-raw" else None
    cfg = PipelineConfig.load(args.symbols, args.lake_uri, args.state_table_prefix, archived_universe=archived)
    if args.job == "audit":
        try:
            report = verify_audit(cfg.lake_root) if args.verify_cache else audit_lake(cfg.lake_root)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            parser.error(f"Cannot audit Bronze: {exc}")
    else:
        with connect("owner") as connection:
            report = run(cfg, StateStore(connection, cfg.state_prefix), args.job, args.end, args.start,
                args.dataset, args.replay_run.resolve() if args.replay_run else None,
                lake_path(args.source_lake) if args.source_lake else None,
                fault=args.inject_fault, replay_symbols=args.symbols if args.job == "replay-from-raw" else None,
                force_fundamentals=args.force_fundamentals, claim_check=args.claim_check)
    if args.report:
        atomic_write(args.report, json_bytes(report))
    print(json.dumps(report if args.job == "audit" else {k: report[k] for k in
        ["run_id", "status", "health_state", "assessment", "universe_version", "universe_selection",
         "fundamentals_skipped_same_utc_day", "source_quality", "task_status_counts",
         "configured_success_pct", "coverage", "source_api_requests", "archive", "audit"]
        if k in report}, default=str, indent=2))
    if args.job == "audit":
        return 0 if report and not any(invalid(summary) for summary in report.values()) else 2
    return 0 if report["status"] in {"completed", "degraded"} else 2


if __name__ == "__main__":
    raise SystemExit(main())
