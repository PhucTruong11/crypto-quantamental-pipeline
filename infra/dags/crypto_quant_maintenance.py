"""Daily storage audit, SHA-256 backup, and isolated restore verification DAG."""
import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from crypto_quant._crypto_quant_common import docker_task

with DAG(
    dag_id="crypto_quant_maintenance",
    schedule=CronDataIntervalTimetable("0 2 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["crypto_quant", "maintenance"],
) as dag:
    # Timeout 4 phút để luôn kết thúc trước lượt batch hourly lúc 02:05 UTC.
    backup = docker_task(
        "verify_storage_and_backup",
        "ops",
        [
            "python", "-m", "src.ops.maintenance",
            "--lake-root", "/data/lake",
            "--backup-dir", "/data/backups",
            "--verify-restore",
        ],
        mode="backup",
        network="none",
        timeout_minutes=4,
        retries=0,
    )
    cleanup = docker_task(
        "prune_quarantine",
        "ingest",
        ["python", "-m", "src.ops.maintenance", "--prune-quarantine-only", "--lake-root", "/data/lake"],
        mode="cleanup",
        network="none",
        timeout_minutes=1,
        retries=0,
    )
    backup >> cleanup
