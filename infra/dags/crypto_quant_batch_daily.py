"""Daily Crypto & DeFi batch pipeline with Astronomer Cosmos DbtTaskGroup (LoadMode.DBT_MANIFEST)."""
import pendulum
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable

from crypto_quant._crypto_quant_common import DAILY_CUTOFF, DAILY_DATE, LAKE_URI, STATE_PREFIX, cosmos_dbt, docker_task

DAILY_AS_OF = (
    "{% if params.as_of_utc %}{{ params.as_of_utc }}"
    "{% elif params.cutoff_utc %}{{ params.cutoff_utc }}"
    "{% else %}"
    "{% set cutoff = (data_interval_end or logical_date or dag_run.run_after).in_timezone('UTC').start_of('day') %}"
    "{% set started_raw = (dag_run.start_date or dag_run.run_after) if dag_run else cutoff %}"
    "{% set started = started_raw.astimezone(cutoff.tzinfo) %}"
    "{% if started.strftime('%Y-%m-%d') == cutoff.strftime('%Y-%m-%d') %}"
    "{{ started.strftime('%Y-%m-%dT%H:00:00Z') }}"
    "{% else %}{{ cutoff.strftime('%Y-%m-%dT00:00:00Z') }}{% endif %}"
    "{% endif %}"
)
DBT_VARS = '{"lake_root": "/data/lake", "as_of_utc": "' + DAILY_AS_OF + '"}'

with DAG(
    dag_id="crypto_quant_batch_daily",
    schedule=CronDataIntervalTimetable("15 0 * * *", timezone="UTC"),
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
            description="Optional explicit UTC day cutoff (YYYY-MM-DDT00:00:00Z) for ingest_daily.",
        ),
        "as_of_utc": Param(
            "",
            type="string",
            pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00:00Z$",
            description="Optional explicit UTC as_of_utc for dbt (defaults to cutoff_utc).",
        ),
    },
    tags=["crypto_quant", "daily", "cosmos"],
) as dag:
    import_pending = docker_task(
        "import_pending_defi",
        "ingest",
        [
            "python", "-m", "src.ingestion.defillama_snapshot", "import-pending",
            "--lake-uri", LAKE_URI,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="rw",
        network="laplaptech-lab",
        retries=0,
    )
    ingest = docker_task(
        "ingest_daily",
        "ingest",
        [
            "python", "-m", "src.ingestion.cli", "daily",
            "--to", DAILY_CUTOFF,
            "--lake-uri", LAKE_URI,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="rw",
        network="laplaptech-lab",
        retries=2,
    )
    audit = docker_task(
        "audit_bronze",
        "dbt",
        ["python", "-m", "src.ingestion.cli", "audit", "--lake-uri", LAKE_URI],
        mode="ro",
        network="none",
        retries=0,
    )
    freshness = docker_task(
        "freshness_daily",
        "dbt",
        [
            "dbt", "source", "freshness",
            "--project-dir", "/app/dbt",
            "--profiles-dir", "/app/dbt",
            "--target", "dev",
            "--vars", DBT_VARS,
        ],
        mode="ro",
        network="none",
        retries=0,
    )
    dbt_daily, dbt_tests = cosmos_dbt("dbt_daily", ["+tag:daily", "+tag:ops"], DBT_VARS)
    history = docker_task(
        "ingest_defillama_history", "ingest",
        ["python", "-m", "src.ingestion.defillama_history", "--end", DAILY_DATE, "--lake-uri", LAKE_URI],
        mode="history", timeout_minutes=20, retries=2,
    )
    # The optional history model is outside the static Cosmos manifest.
    build_history = docker_task(
        "dbt_defillama_history", "dbt",
        [
            "dbt", "build", "--project-dir", "/app/dbt", "--profiles-dir", "/app/dbt",
            "--target", "dev", "--select", "fact_defillama_history", "assert_defillama_history",
            "--vars", '{"lake_root": "/data/lake", "defillama_history_end": "' + DAILY_DATE + '"}',
        ],
        mode="dbt", network="none",
    )
    publish = docker_task(
        "publish_daily",
        "publish",
        [
            "python", "-m", "src.load.cli", "publish",
            "--scope", "daily",
            "--as-of", DAILY_AS_OF,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="publish",
        network="laplaptech-lab",
        retries=1,
    )

    import_pending >> ingest >> audit >> freshness >> dbt_daily >> dbt_tests >> history >> build_history >> publish
