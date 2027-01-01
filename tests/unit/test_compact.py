"""Compact services and low-cardinality metrics, without Docker or a live database."""
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

from infra.compact import exporter


def test_compact_budget_and_boundaries():
    root = Path(exporter.__file__).parent
    services = yaml.safe_load((root / "compose.yaml").read_text())["services"]
    assert sum(s["cpus"] for s in services.values()) == pytest.approx(0.35)
    assert sum(int(s["mem_limit"][:-1]) for s in services.values()) == 1152
    for service in services.values():
        assert service["mem_limit"] == service["memswap_limit"]
        assert all(port.startswith("127.0.0.1:") for port in service.get("ports", []))
        assert "docker.sock" not in str(service)
        assert "owner.env" not in str(service)
    monitor = yaml.safe_load((root / "monitor.yaml").read_text(encoding="utf8"))["services"]
    home = monitor["grafana"]["environment"]["GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"]
    provider = yaml.safe_load((root / "monitor-dashboards.yml").read_text())["providers"][0]
    assert provider["options"]["path"] == "/etc/monitor"
    assert home == "/etc/monitor/monitor.json"
    assert f"./monitor.json:{home}:ro" in monitor["grafana"]["volumes"]
    for name in ("serving.json", "monitor.json"):
        panels = json.loads((root / name).read_text(encoding="utf8"))["panels"]
        assert panels and len({p["id"] for p in panels}) == len(panels)


def test_exporter_uses_reader_and_expires_samples(monkeypatch, tmp_path):
    db = MagicMock()
    summary = MagicMock()
    summary.fetchone.return_value = (186, 0, 0, 14, 15, 100, 101)
    present = MagicMock()
    present.fetchone.return_value = (True,)
    missing = MagicMock()
    missing.fetchone.return_value = (False,)
    ih_row = MagicMock()
    ih_row.fetchone.return_value = (88.0, 2, 1, 1, 0, 0, 3)
    db.return_value.__enter__.return_value.execute.side_effect = [
        None, summary, [("daily", 100, True), ("ops", None, False)],
        present, [("hourly", "DEGRADED", {"coverage_pct": 98.0})],
        present, ih_row,
        present, [("BTC", 85, 300), ("ETH", 85, 200)],
        None, summary, [], missing, missing, missing,
        None, summary,
    ]
    monkeypatch.setattr(exporter, "connect", db)
    monkeypatch.setattr(exporter, "Path", lambda path: tmp_path / Path(path).relative_to("/metrics"))
    monkeypatch.setattr(exporter.time, "time", lambda: 110)
    (tmp_path / "hourly.json").write_text('{"duration":90,"success":0,"ended":108}')
    stats = tmp_path / "resources.json"
    stats.write_text('{"cores":1.5,"bytes":900,"timestamp":95,"free_bytes":12345678,"disk_bytes":80000000,"host_ram_used_ratio":0.42}')
    text = exporter.collect().decode()
    assert 'quant_release_degraded{scope="hourly"} 1' in text
    assert 'quant_release_coverage_ratio{scope="hourly"} 0.980000' in text
    assert 'quant_ingestion_coverage_ratio 0.880000' in text
    assert 'quant_open_gaps_over_3h 1' in text
    assert 'quant_resolved_gaps_24h 3' in text
    assert 'quant_options_slot_seconds{currency="BTC"} 85.0' in text
    assert 'quant_options_contracts{currency="ETH"} 200' in text
    assert "quant_workspace_total_bytes 80000000" in text
    assert "quant_host_ram_used_ratio 0.42" in text
    db.assert_called_once_with("reader")
    assert "quant_fresh 186.0" in text
    assert 'quant_release_timestamp_seconds{scope="daily"} 100.0' in text
    assert 'quant_publish_failed{scope="daily"} 1' in text
    assert 'quant_publish_failed{scope="ops"} 0' in text
    assert 'quant_release_timestamp_seconds{scope="ops"}' not in text
    assert 'quant_cli_success{dag="hourly"} 0.0' in text
    assert "quant_compact_cpu_cores 1.5" in text
    assert "quant_workspace_free_bytes 12345678" in text
    stats.write_text('{"cores":1.5,"bytes":900,"timestamp":70}')
    stale = exporter.collect()
    assert b"quant_compact_cpu_cores" not in stale and b"quant_workspace_free_bytes" not in stale
    summary.fetchone.return_value = None
    with pytest.raises(ValueError, match="Missing Ops"):
        exporter.collect()


def test_dag_profile_excludes_other_containers_and_rejects_partial_logs():
    from infra.compact.task_profile import summarize

    start = "2026-01-01T00:00:00Z [DAG TEST] starting task_id=audit map_index=-1"
    end = "2026-01-01T00:00:03Z [DAG TEST] end task task_id=audit map_index=-1"
    samples = [[1767225601, [["task", "a", 12, .3, 10], ["cli", "b", 100, 4, 500]]],
               [1767225602, [["task", "a", 10, .7, 20]]]]
    launch = "2026-01-01T00:00:01Z Starting docker container from image test"
    assert summarize([start, launch, end], samples) == [
        {"task": "audit", "wall_s": 3, "before_docker_s": 1,
         "samples": 2, "peak_mib": 12, "cpu_s": .7, "io_bytes": 20}]
    with pytest.raises(ValueError):
        summarize([start], samples)


@pytest.mark.parametrize("lab", ["p4", "p5d"])
def test_rehearsal_budget_and_isolation(lab):
    root = Path(exporter.__file__).resolve().parents[1] / "rehearsal"
    raw_text = (root / "compose.yaml").read_text(encoding="utf-8")
    assert "laplaptech-lab" not in raw_text
    class _ComposeLoader(yaml.SafeLoader):
        pass

    _ComposeLoader.add_constructor("!override", lambda ldr, node: ldr.construct_sequence(node))
    compose = yaml.load(raw_text.replace("${DRILL:-p4}", lab), Loader=_ComposeLoader)
    assert compose["networks"]["default"]["name"] == f"quant-{lab}"
    services = compose["services"]
    if lab == "p5d":
        overlay = yaml.safe_load((root / "kafka.yaml").read_text(encoding="utf-8"))
        for name, settings in overlay["services"].items():
            services.setdefault(name, {}).update(settings)
        assert "broker" in services and "laplaptech-lab" not in str(services)
        assert services["api"]["ports"] == ["127.0.0.1:13013:8080"]
        assert services["console"]["ports"] == ["127.0.0.1:13014:8080"]
        assert services["console"]["environment"]["KAFKA_BROKERS"] == "broker:9092"
        assert "ports" not in services["broker"] and "scheduler" not in services
    # One task at a time. Bootstrap runs separately, never alongside the CLI.
    stack_services = {k: v for k, v in services.items() if k != "bootstrap"}
    assert sum(int(s["mem_limit"][:-1]) for s in stack_services.values()) + 1024 == 4096
    assert sum(float(s["cpus"]) for s in stack_services.values()) + 1.0 == pytest.approx(2.0)
    for name, service in services.items():
        assert service["mem_limit"] == service["memswap_limit"], name
        assert all(port.startswith("127.0.0.1:") for port in service.get("ports", [])), name
        if name != "cli":
            assert "docker.sock" not in str(service), name
        if name not in ("bootstrap",):
            assert "owner.env" not in str(service), name
