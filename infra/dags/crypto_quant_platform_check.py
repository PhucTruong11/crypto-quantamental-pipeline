from datetime import timedelta
import os

import pendulum
from airflow.sdk import DAG
from docker.types import Mount
from budget_docker import BudgetDockerOperator

root = os.environ["CRYPTO_QUANT_HOST_ROOT"]
with DAG("crypto_quant_platform_check", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
         max_active_runs=1, max_active_tasks=1, is_paused_upon_creation=True,
         tags=["crypto_quant", "infrastructure"]) as dag:
    check = BudgetDockerOperator(
        task_id="verify_runtime", resource_project="crypto_quant", resource_stage="check",
        image=os.getenv("CRYPTO_QUANT_RUNTIME_IMAGE", "crypto-quant-runtime:local-v1"),
        command=["python", "/app/check.py"],
        docker_url="unix://var/run/docker.sock", api_version="auto",
        network_mode=os.getenv("CRYPTO_QUANT_DOCKER_NETWORK", "laplaptech-lab"),
        mount_tmp_dir=False, auto_remove="force",
        mounts=[Mount("/run/crypto/settings.env", f"{root}/.env", type="bind", read_only=True),
                Mount("/run/crypto/owner.env", f"{root}/.local/owner.env", type="bind", read_only=True),
                Mount("/data/lake", f"{root}/{os.getenv('CRYPTO_QUANT_LAKE_SUBPATH', '.local/lake')}", type="bind"),
                Mount("/data/duckdb", f"{root}/{os.getenv('CRYPTO_QUANT_DUCKDB_SUBPATH', '.local/duckdb')}", type="bind")],
        execution_timeout=timedelta(minutes=5), do_xcom_push=False,
        log_opts_max_size="10m", log_opts_max_file="3",
    )
    # These .env strings are Docker bind paths, not files for Jinja to load.
    check.template_ext = ()
