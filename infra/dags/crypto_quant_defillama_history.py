"""Decoupled DefiLlama 90-day retrospective history pipeline and Serving publish DAG."""
import pendulum
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable

from crypto_quant._crypto_quant_common import DAILY_CUTOFF, DAILY_DATE, LAKE_URI, docker_task

with DAG(
    dag_id="crypto_quant_defillama_history",
    schedule=CronDataIntervalTimetable("45 1 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "cutoff_utc": Param(
            "",
            type="string",
            pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}T00:00:00Z$",
            description="Optional explicit UTC day cutoff (YYYY-MM-DDT00:00:00Z) for history capture and publish.",
        ),
    },
    tags=["crypto_quant", "history"],
) as dag:
    ingest_history = docker_task(
        "ingest_defillama_history",
        "ingest",
        ["python", "-m", "src.ingestion.defillama_history", "--end", DAILY_DATE, "--lake-uri", LAKE_URI],
        mode="history",
        timeout_minutes=20,
        retries=2,
    )
    # The optional history model is outside the static Cosmos manifest.
    build_history = docker_task(
        "dbt_defillama_history",
        "dbt",
        [
            "dbt", "build", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
            "--target", "dev", "--select", "fact_defillama_history", "assert_defillama_history",
            "--vars", '{"lake_root": "/data/lake", "defillama_history_end": "' + DAILY_DATE + '"}',
        ],
        mode="dbt",
        network="none",
        retries=0,
    )
    publish_history = docker_task(
        "publish_defillama_history",
        "publish",
        [
            "python", "-m", "src.load.cli", "publish",
            "--scope", "history",
            "--as-of", DAILY_CUTOFF,
            "--no-ops",
        ],
        mode="publish",
        network="laplaptech-lab",
        retries=1,
    )

    ingest_history >> build_history >> publish_history
