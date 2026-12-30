"""Run one paused DAG on the selected copy only. Start after bootstrap, with no other writers."""
import argparse
import json
import os
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path

repo = Path(__file__).resolve().parents[2]


def run(period, stamp, kafka=False, p63=None):
    if p63 not in (None, "p63a", "p63b") or (p63 and kafka):
        raise ValueError("Unknown or conflicting rehearsal target")
    lab = "p5d" if kafka else (p63 or "p4")
    root = repo / ".local" / lab
    compose = ["docker", "compose", "-p", f"quant-{lab}", "--env-file", str(root / "compose.env"),
               "-f", str(repo / "infra/rehearsal/compose.yaml")]
    if kafka:
        compose += ["-f", str(repo / "infra/rehearsal/kafka.yaml")]
    settings = dict(line.split("=", 1) for line in (root / "compose.env").read_text().splitlines() if line)
    if ("DRILL" in os.environ or settings.get("DRILL", "p4") != lab
            or not settings["P4_ROOT"].endswith(f"/.local/{lab}")):
        raise SystemExit("Unexpected drill directory")
    cutoff = datetime.strptime(stamp, "%Y-%m-%dT%H:00:00Z").replace(tzinfo=UTC)
    if cutoff > datetime.now(UTC):
        raise ValueError("Future UTC cutoff")
    conf = {"cutoff_utc": stamp}
    if period == "daily":
        conf = {"cutoff_utc": stamp[:10] + "T00:00:00Z", "as_of_utc": stamp}
    if any(key.startswith("P4_") for key in os.environ):
        raise SystemExit("Use only the isolated compose.env")
    active = subprocess.check_output(["docker", "ps", "--format", "{{.Names}} {{.Image}}"], text=True)
    if any(key in active for key in ("airflow-scheduler", "crypto-quant-runtime", "crypto-quant-events",
                                     f"quant-{lab}-cli", f"quant-{lab}-run")):
        raise SystemExit("Scheduler or workload active")
    start = time.monotonic()
    result = subprocess.run([*compose, "run", "--name", f"quant-{lab}-run", "--rm", "--no-deps", "cli",
                             "dags", "test", "-c", json.dumps(conf), "crypto_quant_batch_" + period])
    record = {"duration": time.monotonic() - start, "success": int(result.returncode == 0), "ended": time.time()}
    path = root / "metrics" / f"{period}.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(record))
    tmp.replace(path)
    result.check_returncode()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period", choices=("hourly", "daily"))
    parser.add_argument("as_of")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--kafka", action="store_true")
    mode.add_argument("--p63", choices=("p63a", "p63b"))
    args = parser.parse_args()
    run(args.period, args.as_of, args.kafka, args.p63)
