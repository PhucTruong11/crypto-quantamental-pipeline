"""Join one sequential Airflow dags test log to its Docker JSONL samples."""
import argparse
import json
import re
from datetime import datetime
from pathlib import Path

TASK = re.compile(r"^(\S+) .*?\[DAG TEST\] (starting|end task) task_id=(\S+)")


def summarize(lines, samples):
    # Only fresh one-task containers are labelled "task" by the rehearsal sampler.
    points = [(ts, row) for ts, rows, *_ in samples for row in rows if row[0] == "task"]
    result = []
    active = None
    for line in lines:
        if active and "Starting docker container from image" in line:
            launch = datetime.fromisoformat(line.split()[0]).timestamp()
        marker = TASK.match(line)
        if not marker:
            continue
        stamp, action, task = marker.groups()
        now = datetime.fromisoformat(stamp).timestamp()
        if action == "starting":
            if active:
                raise ValueError("Expected sequential tasks")
            active = (task, now)
            launch = None
            continue
        if not active or active[0] != task or now < active[1]:
            raise ValueError("Mismatched task boundary")
        start = active[1]
        rows = [row for ts, row in points if start <= ts < now]
        if len({row[1] for row in rows}) > 1:
            raise ValueError(f"Ambiguous Docker samples for {task}")
        result.append(dict(task=task, wall_s=round(now - start, 3),
                           before_docker_s=round(launch - start, 3) if launch else None, samples=len(rows),
                           peak_mib=max((row[2] for row in rows), default=None),
                           cpu_s=max((row[3] for row in rows), default=None),
                           io_bytes=max((row[4] for row in rows), default=None)))
        active = None
    if active or not result or not any(row["samples"] for row in result):
        raise ValueError("Incomplete log or no matching task samples")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("samples", type=Path)
    args = parser.parse_args()
    with args.log.open(encoding="utf-8-sig") as log, args.samples.open(encoding="utf-8-sig") as samples:
        print(json.dumps(summarize(log, map(json.loads, samples)), indent=2))
