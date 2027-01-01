"""Offline contract tests for infra/dags/ (Airflow 3, Cosmos manifest, BudgetDockerOperator, least privilege)."""
import importlib.util
import json
import re
import sys
import types
from datetime import UTC, datetime, timedelta
from enum import Enum
from hashlib import sha256
from pathlib import Path

import jinja2
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = ROOT / "infra" / "dags"
PLATFORM_DIR = ROOT.parent / "airflow-platform"

FALLBACK_POLICY = {
    "version": 1,
    "host": {"memory_mib": 8192, "processors": 6, "swap_mib": 2048, "engine_overhead_mib": 512},
    "headroom_mib": 768,
    "airflow": {
        "parallelism": 2,
        "max_active_tasks_per_dag": 1,
        "pool": "platform_memory",
        "pool_slots": 4,
        "slot_mib": 512,
    },
    "services": {"metadata": {"memory_mib": 512, "cpus": 0.5}},
    "projects": {
        "crypto_quant": {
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
    },
}


class _FakeDateTime:
    def __init__(self, dt):
        self._dt = dt
        self.tzinfo = dt.tzinfo

    def in_timezone(self, tz):
        assert tz == "UTC"
        return _FakeDateTime(self._dt.astimezone(UTC))

    def astimezone(self, tz):
        return _FakeDateTime(self._dt.astimezone(tz))

    def start_of(self, unit):
        if unit == "hour":
            return _FakeDateTime(self._dt.replace(minute=0, second=0, microsecond=0))
        if unit == "day":
            return _FakeDateTime(self._dt.replace(hour=0, minute=0, second=0, microsecond=0))
        raise ValueError(unit)

    def strftime(self, fmt):
        return self._dt.strftime(fmt)

    def __gt__(self, other):
        return self._dt > (other._dt if isinstance(other, _FakeDateTime) else other)


def _load_policy():
    policy_path = PLATFORM_DIR / "resources.json"
    if policy_path.is_file():
        return json.loads(policy_path.read_text(encoding="utf-8"))
    return FALLBACK_POLICY


def _load_dags(monkeypatch, host_root="/run/desktop/mnt/host/d/Dev/Project/Stock_Prediction"):
    policy = _load_policy()
    created_dags = {}
    active_dag = []

    class FakeParam:
        def __init__(self, default, **kwargs):
            self.default = default
            self.kwargs = kwargs

    class FakeTimetable:
        def __init__(self, cron, timezone="UTC"):
            self.cron = cron
            self.timezone = timezone

    class FakeMount:
        def __init__(self, target, source, type="bind", read_only=False):
            self.target = target
            self.source = source
            self.type = type
            self.read_only = read_only

    class FakeDAG:
        def __init__(self, dag_id, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks = {}
            self.edges = []
            self.task_groups = {}
            created_dags[dag_id] = self

        def __enter__(self):
            active_dag.append(self)
            return self

        def __exit__(self, exc_type, exc, tb):
            active_dag.pop()

    class FakeBudgetDockerOperator:
        template_ext = (".sh", ".bash", ".env")

        def __init__(self, *, task_id, resource_project, resource_stage, **kwargs):
            for forbidden in ("mem_limit", "cpus", "pool", "pool_slots"):
                assert forbidden not in kwargs, f"Forbidden override {forbidden} on {task_id}"
            project_cfg = policy["projects"][resource_project]
            stage_cfg = project_cfg["tasks"][resource_stage]
            self.task_id = task_id
            self.resource_project = resource_project
            self.resource_stage = resource_stage
            self.budget = stage_cfg
            self.kwargs = kwargs
            self.dag = kwargs.get("dag") or active_dag[-1]
            self.dag.tasks[task_id] = self

        def __rshift__(self, other):
            self.dag.edges.append((self.task_id, other.task_id))
            return other

    class FakeDbtResourceType(Enum):
        MODEL = "model"
        SNAPSHOT = "snapshot"
        SEED = "seed"
        TEST = "test"
        SOURCE = "source"

    class FakeExecutionMode(Enum):
        DOCKER = "docker"

    class FakeLoadMode(Enum):
        DBT_MANIFEST = "dbt_manifest"

    class FakeSourceRenderingBehavior(Enum):
        NONE = "none"

    class FakeTestBehavior(Enum):
        NONE = "none"

    class FakeConfigObj:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class FakeNode:
        def __init__(self, name, resource_type):
            self.name = name
            self.resource_type = resource_type

    class FakeDbtTaskGroup:
        def __init__(self, *, group_id, project_config, execution_config, render_config):
            self.task_id = group_id
            self.group_id = group_id
            self.project_config = project_config
            self.execution_config = execution_config
            self.render_config = render_config
            self.dag = active_dag[-1]
            self.dag.task_groups[group_id] = self
            manifest = json.loads(Path(project_config.manifest_path).read_text(encoding="utf-8"))
            type_map = {
                "seed": FakeDbtResourceType.SEED,
                "snapshot": FakeDbtResourceType.SNAPSHOT,
                "model": FakeDbtResourceType.MODEL,
            }
            # Both schedules select tagged resources and their upstream dependencies.
            tags = {selector.removeprefix("+tag:") for selector in render_config.select}
            nodes = manifest["nodes"]
            pending = [key for key, value in nodes.items() if tags.intersection(value["tags"])]
            selected = set()
            while pending:
                key = pending.pop()
                if key in selected or key not in nodes:
                    continue
                selected.add(key)
                pending.extend(nodes[key]["depends_on"].get("nodes", []))
            excluded = {selector.removeprefix("tag:") for selector in render_config.exclude}
            for key in sorted(selected):
                if excluded.intersection(nodes[key]["tags"]):
                    continue
                node = nodes[key]
                rtype = type_map.get(node["resource_type"])
                if rtype is None:
                    continue
                converter = render_config.node_converters[rtype]
                converter(
                    dag=self.dag,
                    task_group=self,
                    task_id=f"{group_id}.{node['name']}",
                    node=FakeNode(node["name"], rtype),
                )

        def __rshift__(self, other):
            self.dag.edges.append((self.task_id, other.task_id))
            return other

    fake_pendulum = types.ModuleType("pendulum")
    fake_pendulum.datetime = lambda y, m, d, tz="UTC": (y, m, d, tz)

    fake_airflow = types.ModuleType("airflow")
    fake_sdk = types.ModuleType("airflow.sdk")
    fake_sdk.DAG = FakeDAG
    fake_sdk.Param = FakeParam
    fake_tt_pkg = types.ModuleType("airflow.timetables")
    fake_tt_mod = types.ModuleType("airflow.timetables.interval")
    fake_tt_mod.CronDataIntervalTimetable = FakeTimetable

    fake_cosmos = types.ModuleType("cosmos")
    fake_cosmos.DbtTaskGroup = FakeDbtTaskGroup
    fake_cosmos.ExecutionConfig = FakeConfigObj
    fake_cosmos.ProjectConfig = FakeConfigObj
    fake_cosmos.RenderConfig = FakeConfigObj
    fake_cosmos_const = types.ModuleType("cosmos.constants")
    fake_cosmos_const.DbtResourceType = FakeDbtResourceType
    fake_cosmos_const.ExecutionMode = FakeExecutionMode
    fake_cosmos_const.LoadMode = FakeLoadMode
    fake_cosmos_const.SourceRenderingBehavior = FakeSourceRenderingBehavior
    fake_cosmos_const.TestBehavior = FakeTestBehavior

    fake_budget = types.ModuleType("budget_docker")
    fake_budget.BudgetDockerOperator = FakeBudgetDockerOperator

    fake_docker = types.ModuleType("docker")
    fake_docker_types = types.ModuleType("docker.types")
    fake_docker_types.Mount = FakeMount

    fake_pkg = types.ModuleType("crypto_quant")
    fake_pkg.__path__ = [str(DAGS_DIR)]

    for name, mod in {
        "pendulum": fake_pendulum,
        "airflow": fake_airflow,
        "airflow.sdk": fake_sdk,
        "airflow.timetables": fake_tt_pkg,
        "airflow.timetables.interval": fake_tt_mod,
        "cosmos": fake_cosmos,
        "cosmos.constants": fake_cosmos_const,
        "budget_docker": fake_budget,
        "docker": fake_docker,
        "docker.types": fake_docker_types,
        "crypto_quant": fake_pkg,
    }.items():
        monkeypatch.setitem(sys.modules, name, mod)

    monkeypatch.setenv("CRYPTO_QUANT_HOST_ROOT", host_root)
    sys.modules.pop("crypto_quant._crypto_quant_common", None)

    ignore_patterns = [
        line.strip()
        for line in (DAGS_DIR / ".airflowignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    loaded_files = []
    for path in sorted(DAGS_DIR.glob("*.py")):
        if any(re.search(pat, path.name) for pat in ignore_patterns):
            continue
        spec = importlib.util.spec_from_file_location(f"dag_test_{path.stem}", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        loaded_files.append(path.name)

    return created_dags, loaded_files, sys.modules["crypto_quant._crypto_quant_common"]


def test_airflowignore_skips_helper_and_cosmos_dir(monkeypatch):
    dags, loaded_files, _ = _load_dags(monkeypatch)
    ignore_text = (DAGS_DIR / ".airflowignore").read_text(encoding="utf-8")
    assert "_crypto_quant_common.py" not in loaded_files
    assert re.search(r"^\^\\\.cosmos/", ignore_text, re.MULTILINE)
    assert set(dags) == {
        "crypto_quant_platform_check",
        "crypto_quant_batch_hourly",
        "crypto_quant_batch_daily",
        "crypto_quant_defillama_history",
        "crypto_quant_watchdog",
        "crypto_quant_maintenance",
    }


def test_rehearsal_does_not_join_shared_network(monkeypatch):
    dags, _, _ = _load_dags(monkeypatch, "/repo/.local/p4")
    for period in ("hourly", "daily"):
        tasks = dags[f"crypto_quant_batch_{period}"].tasks
        assert tasks[f"ingest_{period}"].kwargs["network_mode"] == "quant-p4"
        assert tasks[f"publish_{period}"].kwargs["network_mode"] == "quant-p4"
        assert tasks[f"dbt_{period}_models"].kwargs["network_mode"] == "none"


def test_selective_claims_only_on_p63b_publish(monkeypatch):
    for lab in ("p63a", "p63b"):
        dags, _, _ = _load_dags(monkeypatch, "/repo/.local/" + lab)
        for suffix in ("batch_hourly", "batch_daily", "defillama_history"):
            for name, task in dags["crypto_quant_" + suffix].tasks.items():
                if "network_mode" not in task.kwargs:
                    continue
                assert task.kwargs["network_mode"] in {"none", "quant-" + lab}
                env = task.kwargs["environment"]
                enabled = lab == "p63b" and name.startswith("publish_")
                assert ("SERVING_SELECTIVE_CLAIMS" in env) == enabled
                assert ("SERVING_CLAIM_CHECK_DIR" in env) == enabled


def test_local_selective_events_are_opt_in(monkeypatch):
    for flag in ("0", "1"):
        monkeypatch.setenv("CRYPTO_QUANT_SELECTIVE_EVENTS", flag)
        dags, _, _ = _load_dags(monkeypatch)
        tasks = dags["crypto_quant_batch_daily"].tasks
        publish = tasks["publish_daily"].kwargs
        assert publish["environment"].get("SERVING_SELECTIVE_CLAIMS", "0") == flag
        assert "SERVING_CLAIM_CHECK_DIR" not in tasks["ingest_daily"].kwargs["environment"]
        assert publish["network_mode"] == "laplaptech-lab"


def test_aws_network_and_image_override_keeps_dbt_offline(monkeypatch):
    monkeypatch.setenv("CRYPTO_QUANT_DOCKER_NETWORK", "quant-aws")
    monkeypatch.setenv("CRYPTO_QUANT_RUNTIME_IMAGE", "crypto-quant-runtime:aws-v1")
    dags, _, _ = _load_dags(monkeypatch, "/srv/crypto-quant")
    check = dags["crypto_quant_platform_check"].tasks["verify_runtime"].kwargs
    assert check["network_mode"] == "quant-aws"
    assert check["image"] == "crypto-quant-runtime:aws-v1"
    for period in ("hourly", "daily"):
        tasks = dags[f"crypto_quant_batch_{period}"].tasks
        assert tasks[f"ingest_{period}"].kwargs["network_mode"] == "quant-aws"
        assert tasks[f"publish_{period}"].kwargs["network_mode"] == "quant-aws"
        assert tasks[f"dbt_{period}_models"].kwargs["network_mode"] == "none"
        assert tasks[f"publish_{period}"].kwargs["image"] == "crypto-quant-runtime:aws-v1"
    wd_task = next(iter(dags["crypto_quant_watchdog"].tasks.values()))
    mnt_task = next(iter(dags["crypto_quant_maintenance"].tasks.values()))
    assert wd_task.kwargs["network_mode"] == "quant-aws"
    assert mnt_task.kwargs["network_mode"] == "none"


def test_all_dags_enforce_platform_guardrails_and_edges(monkeypatch):
    dags, _, _ = _load_dags(monkeypatch)
    expected_edges = {
        "crypto_quant_platform_check": [],
        "crypto_quant_batch_hourly": [
            ("repair_known_gaps", "ingest_hourly"),
            ("ingest_hourly", "audit_bronze"),
            ("audit_bronze", "freshness_hourly"),
            ("freshness_hourly", "dbt_hourly"),
            ("dbt_hourly", "dbt_hourly_models"),
            ("dbt_hourly_models", "dbt_hourly_tests"),
            ("dbt_hourly_tests", "refresh_ops_hourly"),
            ("refresh_ops_hourly", "publish_hourly"),
            ("publish_hourly", "deribit_options_hourly"),
        ],
        "crypto_quant_batch_daily": [
            ("import_pending_defi", "ingest_daily"),
            ("ingest_daily", "audit_bronze"),
            ("audit_bronze", "freshness_daily"),
            ("freshness_daily", "dbt_daily"),
            ("dbt_daily", "dbt_daily_models"),
            ("dbt_daily_models", "dbt_daily_tests"),
            ("dbt_daily_tests", "publish_daily"),
        ],
        "crypto_quant_defillama_history": [
            ("ingest_defillama_history", "dbt_defillama_history"),
            ("dbt_defillama_history", "publish_defillama_history"),
        ],
        "crypto_quant_watchdog": [],
        "crypto_quant_maintenance": [
            ("verify_storage_and_backup", "prune_quarantine"),
        ],
    }
    expected_crons = {
        "crypto_quant_batch_hourly": "5 * * * *",
        "crypto_quant_batch_daily": "15 0 * * *",
        "crypto_quant_defillama_history": "45 1 * * *",
        "crypto_quant_watchdog": "30 * * * *",
        "crypto_quant_maintenance": "0 2 * * *",
    }

    for dag_id, dag in dags.items():
        assert dag_id.startswith("crypto_quant_")
        assert dag.kwargs["is_paused_upon_creation"] is True
        assert dag.kwargs["max_active_runs"] == 1
        assert dag.kwargs["max_active_tasks"] == 1
        assert dag.edges == expected_edges[dag_id]

        if dag_id in expected_crons:
            assert dag.kwargs["catchup"] is False
            assert dag.kwargs["schedule"].cron == expected_crons[dag_id]
            assert dag.kwargs["schedule"].timezone == "UTC"
        else:
            assert dag.kwargs["schedule"] is None

        for task in dag.tasks.values():
            assert task.kwargs["log_opts_max_size"] == "10m"
            assert task.kwargs["log_opts_max_file"] == "3"
            assert task.kwargs["do_xcom_push"] is False
            assert task.kwargs["auto_remove"] == "force"
            assert task.kwargs["mount_tmp_dir"] is False
            assert task.template_ext == ()
            if dag_id != "crypto_quant_platform_check":
                env = task.kwargs["environment"]
                assert env["TZ"] == "UTC"
                if task.task_id == "refresh_ops_hourly":
                    assert env["DBT_TARGET_PATH"] == dag.tasks["dbt_hourly_tests"].kwargs["environment"]["DBT_TARGET_PATH"]
                elif "CRYPTO_QUANT_MANIFEST_SHA256" not in env:
                    assert env["DBT_TARGET_PATH"] == "/tmp/target"
                assert env["DBT_LOG_PATH"] == "/tmp/logs"


def test_cosmos_parsers_can_checksum_the_runtime_seed(monkeypatch):
    dags, _, _ = _load_dags(monkeypatch)
    overlay = yaml.safe_load((ROOT / "infra/platform.overlay.yaml").read_text(encoding="utf-8"))
    for period in ("daily", "hourly"):
        group = dags[f"crypto_quant_batch_{period}"].task_groups[f"dbt_{period}"]
        manifest = json.loads(group.project_config.manifest_path.read_text(encoding="utf-8"))
        seed = manifest["nodes"]["seed.crypto_quant.dim_asset_universe"]
        path = seed["original_file_path"]
        # dbt hashes normalized text, whereas Cosmos opens the CSV itself.
        content = (ROOT / "dbt" / path).read_text(encoding="utf-8").strip()
        assert sha256(content.encode()).hexdigest() == seed["checksum"]["checksum"]
        for service in ("airflow-api-server", "airflow-scheduler", "airflow-dag-processor"):
            assert {
                "type": "bind",
                "source": "${CRYPTO_QUANT_REPO:?Use platform.ps1}/dbt/" + path,
                "target": (group.execution_config.dbt_project_path / path).as_posix(),
                "read_only": True,
                "bind": {"create_host_path": False},
            } in overlay["services"][service]["volumes"]


@pytest.mark.parametrize("period,count", [("daily", 6), ("hourly", 3)])
def test_cosmos_task_group_configuration_and_least_privilege(monkeypatch, period, count):
    dags, _, _ = _load_dags(monkeypatch)
    dag = dags[f"crypto_quant_batch_{period}"]
    assert "cosmos" in dag.kwargs["tags"]
    group_id = f"dbt_{period}"
    tg = dag.task_groups[group_id]
    assert tg.render_config.load_method.value == "dbt_manifest"
    assert tg.render_config.group_nodes_by_folder is True
    assert tg.render_config.emit_datasets is False
    selectors = ["+tag:daily", "+tag:ops"] if period == "daily" else ["+tag:hourly"]
    assert tg.render_config.select == selectors
    assert Path(tg.project_config.manifest_path).is_file()

    cosmos_tasks = [t for tid, t in dag.tasks.items() if tid.startswith(group_id + ".")]
    assert len(cosmos_tasks) == count
    assert tg.render_config.exclude == ["tag:silver", "tag:gold", "tag:ops"]
    manifest = json.loads(tg.project_config.manifest_path.read_text(encoding="utf-8"))
    downstream = {tag.removeprefix("tag:") for tag in tg.render_config.exclude}
    # Each model must belong to exactly one side of the Cosmos / dbt split.
    for node in manifest["nodes"].values():
        if node["resource_type"] == "model":
            assert ("bronze" in node["tags"]) != bool(downstream.intersection(node["tags"])), node["name"]
    expected = {"dim_asset_universe", "snap_dim_asset", "brz_ohlcv_1h"}
    if period == "daily":
        expected.update({"brz_ohlcv_1d", "brz_okx_ohlcv_1d", "brz_defillama_daily"})
    assert {t.task_id.split(".")[-1] for t in cosmos_tasks} == expected
    models = dag.tasks[group_id + "_models"]
    cmd = models.kwargs["command"]
    assert cmd[cmd.index("dbt") + 1] == "run"
    assert cmd[cmd.index("--select") + 1:cmd.index("--vars")] == [*selectors, "--exclude", "tag:bronze"]
    tests = dag.tasks[group_id + "_tests"]
    cmd = tests.kwargs["command"]
    assert cmd[cmd.index("--select") + 1:cmd.index("--vars")] == selectors
    assert cmd[cmd.index("dbt") + 1] == "test"
    for task in [*cosmos_tasks, models, tests]:
        env = task.kwargs["environment"]
        assert env["DBT_TARGET_PATH"] == f"/data/duckdb/.dbt-target/{group_id}"
        assert env["DBT_WRITE_JSON"] == "false"
        assert task.kwargs["command"][-1] == dag.tasks[f"freshness_{period}"].kwargs["command"][-1]
        mounts = {m.target: m.read_only for m in task.kwargs["mounts"]}
        assert "/run/crypto/owner.env" not in mounts
        assert "/run/crypto/reader.env" not in mounts
        assert mounts["/data/lake"] is True
        assert mounts["/data/duckdb"] is False
        assert task.kwargs["network_mode"] == "none"
        assert task.resource_stage == "dbt"
        assert "CRYPTO_QUANT_MANIFEST_SHA256" in task.kwargs["environment"]


@pytest.mark.parametrize("period", ["hourly", "daily"])
def test_compact_keeps_seed_snapshot_and_runs_all_selected_models_once(monkeypatch, period):
    monkeypatch.setenv("CRYPTO_QUANT_COMPACT", "1")
    dags, _, _ = _load_dags(monkeypatch)
    dag = dags[f"crypto_quant_batch_{period}"]
    group = f"dbt_{period}"
    assert {tid for tid in dag.tasks if tid.startswith(group + ".")} == {
        group + ".dim_asset_universe", group + ".snap_dim_asset",
    }
    for suffix in ("models", "tests"):
        task = dag.tasks[f"{group}_{suffix}"]
        cmd = task.kwargs["command"]
        assert cmd[cmd.index("--select") + 1:cmd.index("--vars")] == dag.task_groups[group].render_config.select
        assert task.kwargs["environment"]["DBT_CACHE_PARQUET_METADATA"] == "true"


def test_duckdb_access_is_serialized_across_dags(monkeypatch):
    dags, _, _ = _load_dags(monkeypatch)
    for dag in dags.values():
        for task in dag.tasks.values():
            cmd = task.kwargs["command"]
            if task.task_id.startswith(("dbt_", "refresh_ops_")):
                flag = "--exclusive"
            elif task.task_id in {
                "verify_storage_and_backup",
                "check_pipeline_health",
                "publish_hourly",
                "publish_daily",
                "publish_defillama_history",
            }:
                flag = "--shared"
            else:
                assert cmd[0] != "flock"
                continue
            assert cmd[:6] == ["flock", "--no-fork", flag, "--timeout", "120", "/data/duckdb"]
            assert cmd[6] == ("dbt" if flag == "--exclusive" else "python")


def test_least_privilege_mounts_and_network_isolation(monkeypatch):
    dags, _, _ = _load_dags(monkeypatch)

    def mount_map(task):
        return {m.target: m.read_only for m in task.kwargs["mounts"]}

    options = dags["crypto_quant_batch_hourly"].tasks["deribit_options_hourly"]
    assert mount_map(options) == {
        "/run/crypto/settings.env": True, "/run/crypto/owner.env": True, "/data/lake": False,
    }
    assert options.resource_stage == "ingest"
    assert "src.ingestion.deribit" in options.kwargs["command"]
    assert options.kwargs["network_mode"] == "laplaptech-lab"
    hist_dag = dags["crypto_quant_defillama_history"].tasks
    history = hist_dag["ingest_defillama_history"]
    assert mount_map(history) == {"/run/crypto/settings.env": True, "/data/lake": False}
    assert history.resource_stage == "ingest"
    build = hist_dag["dbt_defillama_history"]
    assert mount_map(build) == {"/run/crypto/settings.env": True, "/data/lake": True, "/data/duckdb": False}
    assert build.kwargs["network_mode"] == "none"
    assert "assert_defillama_history" in build.kwargs["command"]
    assert "ingest_defillama_history" not in dags["crypto_quant_batch_daily"].tasks
    assert "dbt_defillama_history" not in dags["crypto_quant_batch_daily"].tasks

    for dag_id, task_id, expected_net in [
        ("crypto_quant_batch_hourly", "audit_bronze", "none"),
        ("crypto_quant_batch_hourly", "freshness_hourly", "none"),
        ("crypto_quant_batch_daily", "audit_bronze", "none"),
        ("crypto_quant_batch_daily", "freshness_daily", "none"),
        ("crypto_quant_watchdog", "check_pipeline_health", "laplaptech-lab"),
    ]:
        task = dags[dag_id].tasks[task_id]
        mounts = mount_map(task)
        assert "/run/crypto/owner.env" not in mounts
        assert mounts["/run/crypto/reader.env"] is True
        assert mounts["/data/lake"] is True
        assert mounts["/data/duckdb"] is True
        assert task.kwargs["network_mode"] == expected_net
        if task_id == "audit_bronze":
            assert ("--verify-cache" in task.kwargs["command"]) == dag_id.endswith("_hourly")
        if task_id.startswith("freshness_"):
            assert task.kwargs["environment"]["DUCKDB_PATH"] == ":memory:"
        if task_id == "check_pipeline_health":
            assert "--check-serving" in task.kwargs["command"]

    for dag_id, task_id, scope in [
        ("crypto_quant_batch_hourly", "publish_hourly", "hourly"),
        ("crypto_quant_batch_daily", "publish_daily", "daily"),
        ("crypto_quant_defillama_history", "publish_defillama_history", "history"),
    ]:
        pub = dags[dag_id].tasks[task_id]
        pub_mounts = mount_map(pub)
        assert pub.resource_stage == "publish"
        assert pub_mounts["/run/crypto/owner.env"] is True
        assert "/run/crypto/reader.env" not in pub_mounts
        assert "/data/lake" not in pub_mounts
        assert pub_mounts["/data/duckdb"] is True
        assert pub.kwargs["network_mode"] == "laplaptech-lab"
        cmd = pub.kwargs["command"]
        assert "src.load.cli" in cmd and "publish" in cmd
        assert cmd[cmd.index("--scope") + 1] == scope
        if scope == "history":
            assert "--no-ops" in cmd

    refresh_ops = dags["crypto_quant_batch_hourly"].tasks["refresh_ops_hourly"]
    refresh_mounts = mount_map(refresh_ops)
    assert "/run/crypto/owner.env" not in refresh_mounts
    assert "/run/crypto/reader.env" not in refresh_mounts
    assert refresh_mounts["/data/lake"] is True
    assert refresh_mounts["/data/duckdb"] is False
    assert refresh_ops.kwargs["network_mode"] == "none"

    maint = dags["crypto_quant_maintenance"].tasks["verify_storage_and_backup"]
    maint_mounts = mount_map(maint)
    assert "/run/crypto/owner.env" not in maint_mounts
    assert maint_mounts["/data/lake"] is True
    assert maint_mounts["/data/duckdb"] is True
    assert maint_mounts["/data/backups"] is False
    cleanup = dags["crypto_quant_maintenance"].tasks["prune_quarantine"]
    assert mount_map(cleanup) == {"/data/lake": True, "/data/lake/_quarantine": False}
    assert cleanup.kwargs["network_mode"] == "none"
    hourly = dags["crypto_quant_batch_hourly"].tasks
    assert hourly["ingest_hourly"].kwargs["trigger_rule"] == "all_done"
    assert mount_map(hourly["repair_known_gaps"]) == mount_map(options)
    assert maint.kwargs["network_mode"] == "none"
    assert maint.kwargs["execution_timeout"] <= timedelta(minutes=4)


def test_cutoff_jinja_templates_handle_scheduled_manual_and_override(monkeypatch):
    _, _, common = _load_dags(monkeypatch)
    env = jinja2.Environment()
    hourly_tpl = env.from_string(common.HOURLY_CUTOFF)
    daily_tpl = env.from_string(common.DAILY_CUTOFF)

    vn_dt = _FakeDateTime(datetime(2026, 12, 24, 11, 5, tzinfo=UTC) - timedelta(hours=7))
    ctx_sched = {"params": {"cutoff_utc": ""}, "data_interval_end": vn_dt, "logical_date": None, "dag_run": None}
    assert hourly_tpl.render(**ctx_sched) == "2026-12-24T04:00:00Z"
    assert daily_tpl.render(**ctx_sched) == "2026-12-24T00:00:00Z"

    ctx_manual = {
        "params": {"cutoff_utc": ""},
        "data_interval_end": None,
        "logical_date": _FakeDateTime(datetime(2026, 12, 24, 6, 30, tzinfo=UTC)),
        "dag_run": None,
    }
    assert hourly_tpl.render(**ctx_manual) == "2026-12-24T06:00:00Z"
    assert daily_tpl.render(**ctx_manual) == "2026-12-24T00:00:00Z"

    ctx_override = {
        "params": {"cutoff_utc": "2026-12-24T04:00:00Z"},
        "data_interval_end": _FakeDateTime(datetime(2026, 12, 26, 9, 5, tzinfo=UTC)),
        "logical_date": None,
        "dag_run": None,
    }
    assert hourly_tpl.render(**ctx_override) == "2026-12-24T04:00:00Z"

    dags, _, _ = _load_dags(monkeypatch)
    hist_tasks = dags["crypto_quant_defillama_history"].tasks
    capture = hist_tasks["ingest_defillama_history"].kwargs["command"]
    build = hist_tasks["dbt_defillama_history"].kwargs["command"]
    pub_hist = hist_tasks["publish_defillama_history"].kwargs["command"]
    for ctx in (ctx_manual, ctx_sched, ctx_override):
        end = env.from_string(capture[capture.index("--end") + 1]).render(**ctx)
        assert end == "2026-12-24"
        assert json.loads(env.from_string(build[-1]).render(**ctx))["defillama_history_end"] == end
        assert env.from_string(pub_hist[pub_hist.index("--as-of") + 1]).render(**ctx) == end + "T00:00:00Z"
        assert env.from_string(common.DAILY_CUTOFF).render(**ctx) == end + "T00:00:00Z"
    freshness_cmd = dags["crypto_quant_batch_daily"].tasks["freshness_daily"].kwargs["command"]
    daily_vars_tpl = env.from_string(freshness_cmd[freshness_cmd.index("--vars") + 1])
    on_time_run = types.SimpleNamespace(
        start_date=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
        run_after=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
    )
    overdue_run = types.SimpleNamespace(
        start_date=datetime(2026, 12, 26, 3, 50, tzinfo=UTC),
        run_after=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
    )
    next_day_run = types.SimpleNamespace(
        start_date=datetime(2026, 12, 27, 1, 10, tzinfo=UTC),
        run_after=datetime(2026, 12, 26, 0, 15, tzinfo=UTC),
    )
    interval_end = _FakeDateTime(datetime(2026, 12, 26, 0, 15, tzinfo=UTC))
    assert json.loads(daily_vars_tpl.render(
        params={"cutoff_utc": "", "as_of_utc": ""}, data_interval_end=interval_end, logical_date=None, dag_run=on_time_run
    ))["as_of_utc"] == "2026-12-26T00:00:00Z"
    assert json.loads(daily_vars_tpl.render(
        params={"cutoff_utc": "", "as_of_utc": ""}, data_interval_end=interval_end, logical_date=None, dag_run=overdue_run
    ))["as_of_utc"] == "2026-12-26T03:00:00Z"
    assert json.loads(daily_vars_tpl.render(
        params={"cutoff_utc": "", "as_of_utc": ""}, data_interval_end=interval_end, logical_date=None, dag_run=next_day_run
    ))["as_of_utc"] == "2026-12-26T00:00:00Z"
    assert json.loads(daily_vars_tpl.render(
        params={"cutoff_utc": "2026-12-24T00:00:00Z", "as_of_utc": ""}, data_interval_end=interval_end, logical_date=None, dag_run=overdue_run
    ))["as_of_utc"] == "2026-12-24T00:00:00Z"
    assert json.loads(daily_vars_tpl.render(
        params={"cutoff_utc": "2026-12-24T00:00:00Z", "as_of_utc": "2026-12-24T04:00:00Z"}, data_interval_end=interval_end, logical_date=None, dag_run=overdue_run
    ))["as_of_utc"] == "2026-12-24T04:00:00Z"


def test_unsupported_mount_mode_and_forbidden_budget_override_rejected(monkeypatch):
    _, _, common = _load_dags(monkeypatch)
    with pytest.raises(ValueError, match="Unsupported mount mode"):
        common.docker_task("bad", "ops", ["true"], mode="admin")
    with pytest.raises(ValueError, match="managed by resources.json"):
        common.docker_task("bad_pool", "ops", ["true"], mode="ro", pool="bypass")
