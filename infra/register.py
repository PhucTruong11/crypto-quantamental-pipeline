"""Merge only this project's budget after checking the shared maintenance window."""
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile

platform = Path(os.environ.get("AIRFLOW_PLATFORM_DIR", Path(__file__).resolve().parents[2] / "airflow-platform"))
sys.path.insert(0, str(platform / "dags"))
from platform_resource_policy import validate_policy  # noqa: E402 -- platform path is configured above

policy_path = platform / "resources.json"
before = policy_path.read_bytes()
policy = json.loads(before)
task = {
    "dbt_threads": 1,
    "services": {},
    "tasks": {
        "check": {"memory_mib": 1024, "cpus": 1},
        "ingest": {"memory_mib": 1024, "cpus": 1},
        "dbt": {"memory_mib": 1024, "cpus": 1},
        "publish": {"memory_mib": 1024, "cpus": 1},
        "ops": {"memory_mib": 512, "cpus": 0.5},
    },
}
entries = [(policy["projects"], "crypto_quant", task)]
for name, mib, cpus in (("ui", 384, 0.5), ("redpanda", 768, 1)):
    entries.append((policy["external_services"], "crypto-quant-" + name,
                    {"compose_project": "crypto-quant", "compose_service": name,
                     "memory_mib": mib, "cpus": cpus, "optional": True}))
changed = False
for section, key, wanted in entries:
    if key in section and section[key] != wanted:
        raise SystemExit("Conflicting registration: " + key)
    if key not in section:
        section[key] = wanted
        changed = True
validate_policy(policy)
if changed:
    running_tasks = subprocess.check_output(
        ["docker", "ps", "-q", "--filter", "label=com.airflow.resource-policy=v1"], text=True
    )
    if running_tasks.strip():
        raise SystemExit("Wait for running platform task containers to drain")
    states = "('queued','running','restarting','deferred')"
    query = f"SELECT (SELECT count(*) FROM dag_run WHERE state IN {states}) + (SELECT count(*) FROM task_instance WHERE state IN {states})"
    count = subprocess.check_output(["docker","exec","airflow-platform-metadata-1","psql","-XAt",
                                     "-U","airflow","-d","airflow_meta","-c",query],text=True)
    if count.strip() != "0":
        raise SystemExit("Platform runs/tasks must drain first")
    with tempfile.NamedTemporaryFile(dir=platform, delete=False) as tmp:
        tmp.write((json.dumps(policy, indent=2) + "\n").encode())
    try:
        if policy_path.read_bytes() != before:
            raise SystemExit("Registry changed concurrently. Retry after reviewing.")
        os.replace(tmp.name, policy_path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)
# Docker needs this child mount point to exist inside the read-only parent DAG mount.
(platform / "dags" / "crypto_quant").mkdir(exist_ok=True)
print("PASS crypto_quant resource registrations")
