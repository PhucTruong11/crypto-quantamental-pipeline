"""Read-only pipeline watchdog DAG: inspects ops freshness and audit failure tables."""
import pendulum
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable

from crypto_quant._crypto_quant_common import docker_task

with DAG(
    dag_id="crypto_quant_watchdog",
    schedule=CronDataIntervalTimetable("30 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "max_lag_hours": Param(3, type="integer", minimum=1),
        "max_daily_release_lag_hours": Param(30, type="integer", minimum=1),
        "as_of_utc": Param(
            "",
            type="string",
            pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$",
            description="Optional UTC timestamp for deterministic watchdog verification.",
        ),
    },
    tags=["crypto_quant", "ops"],
) as dag:
    docker_task(
        "check_pipeline_health",
        "ops",
        [
            "python", "-m", "src.ops.watchdog",
            "--max-lag-hours", "{{ params.max_lag_hours }}",
            "--max-daily-release-lag-hours", "{{ params.max_daily_release_lag_hours }}",
            "--as-of", "{{ params.as_of_utc }}",
            "--check-serving",
        ],
        mode="ro",
        network="laplaptech-lab",
        timeout_minutes=5,
        retries=0,
    )
