"""Run a bounded ingestion or verified Raw replay with the scheduler kept off."""
import argparse
import json
from datetime import datetime
from pathlib import Path

from src.common.config import PipelineConfig, lake_path
from src.common.lake_writer import atomic_write, json_bytes
from src.ingestion.audit import audit_lake
from src.ingestion.batch_runner import run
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
    parser.add_argument("--inject-fault", choices=["before_bronze", "before_commit"])
    args = parser.parse_args(argv)
    if args.job == "replay-from-raw" and not args.replay_run:
        parser.error("Replay requires --replay-run referencing its archived context")
    if args.job == "backfill" and not (args.dataset and args.start and args.end):
        parser.error("Backfill requires --dataset, --from and --to")
    archived = json.loads((args.replay_run / "context.json").read_text())["universe"] if args.job == "replay-from-raw" else None
    cfg = PipelineConfig.load(args.symbols, args.lake_uri, args.state_table_prefix, archived_universe=archived)
    if args.job == "audit":
        report = audit_lake(cfg.lake_root)
    else:
        with connect("owner") as connection:
            report = run(cfg, StateStore(connection, cfg.state_prefix), args.job, args.end, args.start,
                args.dataset, args.replay_run.resolve() if args.replay_run else None,
                lake_path(args.source_lake) if args.source_lake else None,
                fault=args.inject_fault, replay_symbols=args.symbols)
    if args.report:
        atomic_write(args.report, json_bytes(report))
    print(json.dumps(report if args.job == "audit" else {k: report[k] for k in
        ["run_id", "status", "assessment", "universe_version", "universe_selection", "source_quality", "task_status_counts", "configured_success_pct", "source_api_requests", "archive", "audit"]}, default=str, indent=2))
    return 0 if args.job == "audit" or report["status"] == "completed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
