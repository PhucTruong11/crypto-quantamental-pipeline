"""Shared BudgetDockerOperator helper and UTC cutoff macros for crypto_quant DAGs."""
import os
from datetime import timedelta
from hashlib import sha256
from pathlib import Path

from budget_docker import BudgetDockerOperator
from docker.types import Mount

ROOT = os.environ["CRYPTO_QUANT_HOST_ROOT"]
LAKE_SUBPATH = os.environ.get("CRYPTO_QUANT_LAKE_SUBPATH", ".local/phase1a/2026-12-05/lake")
DUCKDB_SUBPATH = os.environ.get("CRYPTO_QUANT_DUCKDB_SUBPATH", ".local/duckdb")
BACKUPS_SUBPATH = os.environ.get("CRYPTO_QUANT_BACKUPS_SUBPATH", ".local/backups")
DUCKDB_FILE = os.environ.get("CRYPTO_QUANT_DUCKDB_FILE", "crypto_quant_gold.duckdb")

LAKE_HOST = f"{ROOT}/{LAKE_SUBPATH}"
DUCKDB_HOST = f"{ROOT}/{DUCKDB_SUBPATH}"
BACKUPS_HOST = f"{ROOT}/{BACKUPS_SUBPATH}"
LAB = ROOT.rsplit("/", 1)[-1] if ROOT.endswith(("/.local/p4", "/.local/p5d", "/.local/p63a", "/.local/p63b")) else ""
SELECTIVE = LAB == "p63b" or (not LAB and os.getenv("CRYPTO_QUANT_SELECTIVE_EVENTS") == "1")
DEFAULT_NETWORK = os.environ.get("CRYPTO_QUANT_DOCKER_NETWORK", "laplaptech-lab")
IMAGE = "crypto-quant-runtime:p5d" if LAB == "p5d" else "crypto-quant-runtime:local-v1"
if SELECTIVE or LAB == "p63a":
    IMAGE = "crypto-quant-runtime:p63"
if os.environ.get("CRYPTO_QUANT_RUNTIME_IMAGE"):
    IMAGE = os.environ["CRYPTO_QUANT_RUNTIME_IMAGE"]
LAKE_URI = "file:///data/lake"
STATE_PREFIX = os.environ.get("CRYPTO_QUANT_STATE_PREFIX", "p1a50_")

HOURLY_CUTOFF = (
    "{% if params.cutoff_utc %}{{ params.cutoff_utc }}"
    "{% else %}{{ (data_interval_end or logical_date or dag_run.run_after)"
    ".in_timezone('UTC').start_of('hour').strftime('%Y-%m-%dT%H:00:00Z') }}{% endif %}"
)
DAILY_DATE = (
    "{% if params.cutoff_utc %}{{ params.cutoff_utc[:10] }}"
    "{% else %}{{ (data_interval_end or logical_date or dag_run.run_after)"
    ".in_timezone('UTC').strftime('%Y-%m-%d') }}{% endif %}"
)
DAILY_CUTOFF = DAILY_DATE + "T00:00:00Z"


def docker_task(
    task_id,
    stage,
    command,
    *,
    mode="rw",
    network="laplaptech-lab",
    timeout_minutes=10,
    retries=0,
    extra_env=None,
    **kwargs,
):
    """Create a BudgetDockerOperator with least-privilege mounts."""
    for forbidden in ("mem_limit", "cpus", "pool", "pool_slots"):
        if forbidden in kwargs:
            raise ValueError(f"{forbidden} is managed by resources.json")
    mounts = [Mount("/run/crypto/settings.env", f"{ROOT}/.env", type="bind", read_only=True)]
    if mode == "rw":
        mounts += [
            Mount("/run/crypto/owner.env", f"{ROOT}/.local/owner.env", type="bind", read_only=True),
            Mount("/data/lake", LAKE_HOST, type="bind"),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind"),
        ]
    elif mode == "options":
        mounts += [
            Mount("/run/crypto/owner.env", f"{ROOT}/.local/owner.env", type="bind", read_only=True),
            Mount("/data/lake", LAKE_HOST, type="bind"),
        ]
    elif mode == "history":
        mounts.append(Mount("/data/lake", LAKE_HOST, type="bind"))
    elif mode == "dbt":
        # dbt only reads Parquet lake and writes DuckDB; no database credentials are mounted.
        mounts += [
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind"),
        ]
    elif mode == "publish":
        # WAP publisher reads DuckDB read-only and writes PostgreSQL Serving via owner credentials.
        mounts += [
            Mount("/run/crypto/owner.env", f"{ROOT}/.local/owner.env", type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind", read_only=True),
        ]
    elif mode == "ro":
        mounts += [
            Mount("/run/crypto/reader.env", f"{ROOT}/.local/reader.env", type="bind", read_only=True),
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind", read_only=True),
        ]
    elif mode == "cleanup":
        # No settings or DB credentials. Lock the existing writer file without write access to Bronze.
        mounts = [
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/lake/_quarantine", f"{LAKE_HOST}/_quarantine", type="bind"),
        ]
    elif mode == "backup":
        mounts += [
            Mount("/data/lake", LAKE_HOST, type="bind", read_only=True),
            Mount("/data/duckdb", DUCKDB_HOST, type="bind", read_only=True),
            Mount("/data/backups", BACKUPS_HOST, type="bind"),
        ]
    else:
        raise ValueError(f"Unsupported mount mode: {mode}")

    # Source freshness scans external Parquet. DuckDB opens file catalogs for writing
    # by default, so keep its scratch catalog in memory on read-only mounts.
    duckdb_path = ":memory:" if command[:3] == ["dbt", "source", "freshness"] else f"/data/duckdb/{DUCKDB_FILE}"
    env = {
        "TZ": "UTC",
        "DUCKDB_PATH": duckdb_path,
        "DBT_TARGET_PATH": "/tmp/target",
        "DBT_LOG_PATH": "/tmp/logs",
        **(extra_env or {}),
    }
    # Lock the shared directory, including on read-only mounts. Keep the fd across
    # exec so the kernel releases it even if the runtime is killed.
    if mode == "dbt" or stage in {"ops", "publish"}:
        lock = "--exclusive" if mode == "dbt" else "--shared"
        command = ["flock", "--no-fork", lock, "--timeout", "120", "/data/duckdb", *command]

    if (LAB == "p5d" or SELECTIVE) and mode == "publish":
        claims = f"{ROOT}/claims" if LAB else f"{ROOT}/.local/claims"
        mounts.append(Mount("/data/claims", claims, type="bind"))
        env["SERVING_CLAIM_CHECK_DIR"] = "/data/claims"
        if SELECTIVE:
            env["SERVING_SELECTIVE_CLAIMS"] = "1"
    if network == "laplaptech-lab":
        network = f"quant-{LAB}" if LAB else DEFAULT_NETWORK

    op = BudgetDockerOperator(
        task_id=task_id,
        resource_project="crypto_quant",
        resource_stage=stage,
        image=IMAGE,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=network,
        command=command,
        mounts=mounts,
        mount_tmp_dir=False,
        environment=env,
        execution_timeout=timedelta(minutes=timeout_minutes),
        retries=retries,
        retry_delay=timedelta(minutes=2),
        auto_remove="force",
        do_xcom_push=False,
        log_opts_max_size="10m",
        log_opts_max_file="3",
        **kwargs,
    )
    # Prevent Jinja from treating .env/.sh bind paths in mounts/command as template files.
    op.template_ext = ()
    return op


def cosmos_dbt(group_id, selectors, dbt_vars):
    """Keep source dependencies in Cosmos and let dbt order downstream models in one writer."""
    from cosmos import DbtTaskGroup, ExecutionConfig, ProjectConfig, RenderConfig
    from cosmos.constants import DbtResourceType, ExecutionMode, LoadMode, SourceRenderingBehavior, TestBehavior

    manifest = Path(__file__).with_name(".cosmos") / "manifest.json"
    digest = sha256(manifest.read_bytes()).hexdigest()

    def task(task_id, verb, selection, **kwargs):
        return docker_task(
            task_id,
            "dbt",
            [
                "dbt", verb,
                "--project-dir", "/app/dbt",
                "--profiles-dir", "/app/dbt",
                "--target", "dev",
                "--select", *selection,
                "--vars", dbt_vars,
            ],
            mode="dbt",
            network="none",
            extra_env={
                "CRYPTO_QUANT_MANIFEST_SHA256": digest,
                # The exclusive DuckDB lock also serializes dbt's partial-parse cache.
                "DBT_TARGET_PATH": f"/data/duckdb/.dbt-target/{group_id}",
                "DBT_WRITE_JSON": "false",
                "MALLOC_ARENA_MAX": "2",
                "DBT_CACHE_PARQUET_METADATA": "true" if compact else "false",
            },
            **kwargs,
        )

    def converter(verb):
        def convert(*, dag, task_group, task_id, node, **kwargs):
            return task(task_id, verb, [node.name], dag=dag, task_group=task_group)

        return convert

    # Compact runs build Bronze in the same dbt process as its downstream models.
    compact = os.environ.get("CRYPTO_QUANT_COMPACT") == "1"
    group = DbtTaskGroup(
        group_id=group_id,
        project_config=ProjectConfig(
            manifest_path=manifest, project_name="crypto_quant", install_dbt_deps=False,
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.DOCKER, dbt_project_path=Path("/app/dbt"),
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.NONE,
            source_rendering_behavior=SourceRenderingBehavior.NONE,
            emit_datasets=False,
            group_nodes_by_folder=True,
            node_conversion_by_task_group=False,
            select=selectors,
            exclude=["tag:silver", "tag:gold", "tag:ops"] + (["tag:bronze"] if compact else []),
            node_converters={
                DbtResourceType.SEED: converter("seed"),
                DbtResourceType.SNAPSHOT: converter("snapshot"),
                DbtResourceType.MODEL: converter("run"),
            },
        ),
    )
    # One dbt process holds the DuckDB lock across the downstream ref() graph.
    selection = selectors if compact else [*selectors, "--exclude", "tag:bronze"]
    models = task(f"{group_id}_models", "run", selection)
    return group, models, task(f"{group_id}_tests", "test", selectors)
