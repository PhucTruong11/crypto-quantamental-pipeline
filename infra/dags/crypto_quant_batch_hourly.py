"""Hourly Crypto & DeFi batch pipeline: Binance 1h ingest -> audit -> freshness -> dbt hourly."""
import pendulum
from airflow.sdk import DAG, Param
from airflow.timetables.interval import CronDataIntervalTimetable

from crypto_quant._crypto_quant_common import HOURLY_CUTOFF, LAKE_URI, STATE_PREFIX, cosmos_dbt, docker_task

DBT_VARS = '{"lake_root": "/data/lake", "as_of_utc": "' + HOURLY_CUTOFF + '"}'

with DAG(
    dag_id="crypto_quant_batch_hourly",
    schedule=CronDataIntervalTimetable("5 * * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    is_paused_upon_creation=True,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "cutoff_utc": Param(
            "",
            type="string",
            pattern=r"^$|^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00:00Z$",
            description="Optional explicit UTC hour cutoff (YYYY-MM-DDTHH:00:00Z) for manual runs.",
        ),
    },
    tags=["crypto_quant", "hourly", "cosmos"],
) as dag:
    # Reuse this run's audit/dbt/WAP chain. Repair failures cannot block healthy symbols.
    repair = docker_task(
        "repair_known_gaps",
        "ingest",
        [
            "python", "-m", "src.ingestion.gap_repair",
            "--lake-uri", LAKE_URI,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="options",
        timeout_minutes=4,
        retries=0,
    )
    ingest = docker_task(
        "ingest_hourly",
        "ingest",
        [
            "python", "-m", "src.ingestion.cli", "hourly",
            "--to", HOURLY_CUTOFF,
            "--lake-uri", LAKE_URI,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="rw",
        network="laplaptech-lab",
        trigger_rule="all_done",
        retries=2,
    )
    audit = docker_task(
        "audit_bronze",
        "dbt",
        ["python", "-m", "src.ingestion.cli", "audit", "--lake-uri", LAKE_URI, "--verify-cache"],
        mode="ro",
        network="none",
        retries=0,
    )
    freshness = docker_task(
        "freshness_hourly",
        "dbt",
        [
            "dbt", "source", "freshness",
            "--project-dir", "/app/dbt",
            "--profiles-dir", "/app/dbt",
            "--target", "dev",
            "--select", "source:lake_bronze.binance_ohlcv_1h",
            "--vars", DBT_VARS,
        ],
        mode="ro",
        network="none",
        retries=0,
    )
    dbt_hourly, models, dbt_tests = cosmos_dbt("dbt_hourly", ["+tag:hourly"], DBT_VARS)
    refresh_ops = docker_task(
        "refresh_ops_hourly",
        "dbt",
        [
            "dbt", "build",
            "--project-dir", "/app/dbt",
            "--profiles-dir", "/app/dbt",
            "--target", "dev",
            "--select", "ops_symbol_freshness", "ops_quality_summary",
            "--vars", DBT_VARS,
        ],
        mode="dbt",
        network="none",
        extra_env={"DBT_TARGET_PATH": "/data/duckdb/.dbt-target/dbt_hourly"},
        retries=0,
    )
    publish = docker_task(
        "publish_hourly",
        "publish",
        [
            "python", "-m", "src.load.cli", "publish",
            "--scope", "hourly",
            "--as-of", HOURLY_CUTOFF,
            "--state-table-prefix", STATE_PREFIX,
        ],
        mode="publish",
        network="laplaptech-lab",
        retries=1,
    )

    # Deribit is a live snapshot, never a historical Binance backfill.
    options = docker_task(
        "deribit_options_hourly",
        "ingest",
        ["python", "-m", "src.ingestion.deribit", "--slot", HOURLY_CUTOFF],
        mode="options",
        timeout_minutes=4,
        retries=1,
    )
    repair >> ingest >> audit >> freshness >> dbt_hourly >> models >> dbt_tests >> refresh_ops >> publish >> options
