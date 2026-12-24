"""Capture today's bulk responses without Docker. Import verified days via normal replay."""
import argparse
import json
import re
import uuid
from datetime import UTC, datetime

from src.common.config import PipelineConfig
from src.common.lake_writer import atomic_write, json_bytes
from src.common.lock import project_write_lock
from src.ingestion.batch_runner import RawReplayCapture, capture_raw, make_context, run
from src.ingestion.universe import context_snapshot


def _archive(root, marker):
    run_id = json.loads(marker.read_text())["run_id"]
    if not re.fullmatch(r"\d{8}T\d{6}-[0-9a-f]{10}", run_id):
        raise ValueError("Invalid snapshot run id")
    folder = root / ".runs" / run_id
    context = json.loads((folder / "context.json").read_text(encoding="utf-8"))
    if (context["job"] != "defillama" or context["datasets"] != []
            or not context["include_fundamentals"]):
        raise ValueError("Unexpected snapshot scope")
    context_snapshot(context)
    return folder


def capture_today(cfg, client=None):
    root = cfg.lake_root
    with project_write_lock(root):
        now = datetime.now(UTC)
        marker = root / "defillama_snapshots" / f"{now.date()}.json"
        if marker.exists():
            return _archive(root, marker)
        context = make_context(cfg, None, "defillama", now)
        run_id = now.strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:10]
        folder, report = capture_raw(cfg, context, run_id, client)
        if report["errors"]:
            raise ValueError("Incomplete DefiLlama capture, retry today")
        archive = RawReplayCapture(folder, root, context["universe_version"])
        archive.verify_all()
        for name in ("protocols", "chains", "fees", "revenue"):
            label = f"defillama/{name}"
            received = datetime.fromisoformat(archive.records[label]["received_at"])
            payload = archive.get(label)
            rows = payload["protocols"] if isinstance(payload, dict) else payload
            if not rows or received.astimezone(UTC).date() != now.date():
                raise ValueError("Empty response or UTC day changed, retry capture")
        atomic_write(marker, json_bytes({"run_id": run_id}))
        return folder


def import_pending(cfg, state, fault=None):
    reports = []
    for marker in sorted((cfg.lake_root / "defillama_snapshots").glob("*.json")):
        if "imported_by" in json.loads(marker.read_text()):
            continue
        folder = _archive(cfg.lake_root, marker)
        report = run(cfg, state, job="replay-from-raw", replay_run=folder, fault=fault)
        if report["status"] != "completed":
            raise RuntimeError(f"Snapshot still pending, inspect run {report['run_id']}")
        atomic_write(marker, json_bytes({"run_id": folder.name, "imported_by": report["run_id"]}))
        reports.append(report)
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["capture", "import-pending"])
    parser.add_argument("--lake-uri", required=True)
    parser.add_argument("--state-table-prefix")
    args = parser.parse_args()
    if (args.action == "import-pending") != bool(args.state_table_prefix):
        parser.error("Specify --state-table-prefix only and always for import-pending")
    cfg = PipelineConfig.load(lake_uri=args.lake_uri, state_prefix=args.state_table_prefix or "")
    if args.action == "capture":
        print(capture_today(cfg))
    else:
        from src.ingestion.state_store import StateStore, connect

        with connect("owner") as connection:
            reports = import_pending(cfg, StateStore(connection, cfg.state_prefix))
            print(json.dumps({"imported": [r["run_id"] for r in reports]}))


if __name__ == "__main__":
    main()
