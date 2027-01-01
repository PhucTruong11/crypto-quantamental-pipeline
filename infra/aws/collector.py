"""Linux host resource collector for AWS 0.01 monitoring (replaces Windows sample.ps1).

Runs on the Linux host so Prometheus, Grafana and Exporter never mount /var/run/docker.sock.
Writes atomic JSON compatible with infra/compact/exporter.py and infra/compact/alerts.yml.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

UNIT_BYTES = {
    "B": 1,
    "kB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "KiB": 1024,
    "MiB": 1024**2,
    "GiB": 1024**3,
}
STAT_RE = re.compile(r"^([0-9a-f]+)\t(\S+)\t([\d.]+)%\t([\d.]+)(B|kB|MB|GB|KiB|MiB|GiB)\s*/")


def parse_stats_output(stats_text: str, labeled_ids: set[str], *, prefix: str = "quant-aws-") -> tuple[int, float, int]:
    """Aggregate CPU cores and resident bytes for matching stack/task containers."""
    seen = 0
    total_cpu_pct = 0.0
    total_bytes = 0.0
    for raw in stats_text.splitlines():
        match = STAT_RE.match(raw.strip())
        if not match:
            continue
        cid, name, cpu_str, mem_str, unit = match.groups()
        if cid not in labeled_ids and not name.startswith(prefix):
            continue
        total_cpu_pct += float(cpu_str)
        total_bytes += float(mem_str) * UNIT_BYTES[unit]
        seen += 1
    return seen, round(total_cpu_pct / 100.0, 6), int(total_bytes)


def sample_once(metrics_dir: Path, workspace_dir: Path, *, prefix: str = "quant-aws-") -> dict[str, int | float] | None:
    ids_out = subprocess.check_output(
        ["docker", "ps", "--filter", "label=com.airflow.project=crypto_quant", "--format", "{{.ID}}"],
        text=True,
        timeout=10,
    )
    labeled_ids = {line.strip() for line in ids_out.splitlines() if line.strip()}
    stats_out = subprocess.check_output(
        ["docker", "stats", "--no-stream", "--format", "{{.ID}}\t{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"],
        text=True,
        timeout=15,
    )
    seen, cores, mem_bytes = parse_stats_output(stats_out, labeled_ids, prefix=prefix)
    if seen == 0:
        return None
    metrics_dir.mkdir(parents=True, exist_ok=True)
    disk = shutil.disk_usage(workspace_dir)
    payload: dict[str, int | float] = {
        "cores": cores,
        "bytes": mem_bytes,
        "free_bytes": disk.free,
        "disk_bytes": disk.total,
        "timestamp": int(time.time()),
    }
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        fields = {k: int(v.split()[0]) for k, v in
                  (line.split(":", 1) for line in meminfo.read_text().splitlines())
                  if k in ("MemAvailable", "MemTotal")}
        if fields.get("MemTotal") and "MemAvailable" in fields:
            payload["host_ram_used_ratio"] = 1 - fields["MemAvailable"] / fields["MemTotal"]
    fd, tmp_name = tempfile.mkstemp(dir=metrics_dir, prefix="resources.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, metrics_dir / "resources.json")
    finally:
        Path(tmp_name).unlink(missing_ok=True)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics-dir", type=Path, required=True, help="Host directory mounted at /metrics in exporter")
    parser.add_argument("--workspace-dir", type=Path, default=None, help="Disk path monitored for free_bytes")
    parser.add_argument("--prefix", default="quant-aws-", help="Compose container name prefix to include")
    parser.add_argument("--interval", type=float, default=10.0, help="Sampling interval in seconds")
    parser.add_argument("--once", action="store_true", help="Collect a single sample and exit")
    args = parser.parse_args()

    if args.interval <= 0:
        raise ValueError("--interval must be positive")
    workspace = (args.workspace_dir or args.metrics_dir).resolve()
    while True:
        sample = sample_once(args.metrics_dir.resolve(), workspace, prefix=args.prefix)
        if args.once:
            print(json.dumps({"written": sample is not None, "sample": sample}))
            return
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
