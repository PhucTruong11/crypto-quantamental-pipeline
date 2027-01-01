"""Unit tests for P7 AWS 0.01 standalone Linux packaging (infra/aws/)."""
from __future__ import annotations

import gzip
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import threading

import duckdb
import pytest
import yaml

from infra.aws.collector import parse_stats_output, sample_once
from infra.aws.ops import (
    PGDUMP_MAGIC,
    REPO,
    create_full_dr_bundle,
    init_aws_state,
    verify_full_dr_bundle,
    warmup_dashboard,
)
from infra.aws.platform_resource_policy import load_policy, task_budget, validate_policy

AWS_DIR = REPO / "infra" / "aws"


def test_aws_resource_policy_fits_4gb_vm_without_co_tenants():
    policy = load_policy(AWS_DIR / "resources.json")
    summary = validate_policy(policy)
    assert policy["host"]["memory_mib"] == 4096
    assert policy["host"]["processors"] == 2
    assert list(policy["projects"]) == ["crypto_quant"]
    assert policy["external_services"] == {}
    assert summary["required_host_mib"] <= 4096
    # Even when P8 enables the optional 448 MiB scheduler, total stays <= 4096 MiB.
    sched_mib = policy["services"]["airflow-scheduler"]["memory_mib"]
    assert policy["services"]["airflow-scheduler"]["optional"] is True
    assert summary["required_host_mib"] + sched_mib <= 4096
    # P4 lesson: web CPU cap must exceed the old 0.08 bottleneck.
    assert policy["projects"]["crypto_quant"]["services"]["web"]["cpus"] >= 0.25
    for stage in ("check", "ingest", "dbt", "publish", "ops"):
        budget = task_budget(policy, "crypto_quant", stage)
        assert budget["dbt_threads"] == 1
        assert budget["pool"] == "platform_memory"


def test_aws_compose_enforces_p7_guardrails():
    compose = yaml.safe_load((AWS_DIR / "compose.yaml").read_text(encoding="utf-8"))
    services = compose["services"]
    # Zero Kafka / Redpanda / Harness / LapLapTech in P7 AWS 0.01 stack.
    assert "redpanda" not in services
    assert "broker" not in services
    assert "events" not in services
    assert "laplaptech" not in json.dumps(compose).lower()
    # Scheduler must stay OFF by default behind p8-scheduler profile.
    assert services["scheduler"]["profiles"] == ["p8-scheduler"]
    # Admin & monitoring ports must bind strictly to 127.0.0.1 loopback.
    assert services["api"]["ports"] == ["127.0.0.1:8080:8080"]
    assert services["web"]["ports"] == ["127.0.0.1:3001:8000"]
    assert services["prometheus"]["ports"] == ["127.0.0.1:9090:9090"]
    assert services["grafana"]["ports"] == ["127.0.0.1:3012:3000"]
    assert "ports" not in services["warehouse"]
    assert "ports" not in services["metadata"]
    assert services["bootstrap"]["environment"]["DUCKDB_PATH"] == "/data/duckdb/crypto_quant_gold.duckdb"
    # Grafana anonymous access must be disabled on AWS.
    assert services["grafana"]["environment"]["GF_AUTH_ANONYMOUS_ENABLED"] == "false"
    # Prometheus retention is 7d on AWS per docs/deployment.md.
    assert "--storage.tsdb.retention.time=7d" in services["prometheus"]["command"]
    # Monitoring containers never mount docker.sock.
    for mon in ("exporter", "prometheus", "grafana"):
        vols = json.dumps(services[mon].get("volumes", []))
        assert "docker.sock" not in vols
    assert "alertmanager" not in services
    # Long-running P8 services recover automatically after VM reboot; one-shot jobs never loop.
    for daemon in (
        "metadata", "warehouse", "api", "processor", "scheduler",
        "web", "caddy", "exporter", "prometheus", "grafana",
    ):
        assert services[daemon].get("restart") == "unless-stopped"
    for oneshot in ("cli", "bootstrap"):
        assert "restart" not in services[oneshot]


def test_manual_linux_rehearsal_caps_include_cli_and_one_task():
    services = yaml.safe_load((AWS_DIR / "compose.yaml").read_text())["services"]
    limits = yaml.safe_load((AWS_DIR / "rehearsal.yaml").read_text())["services"]
    active = [s | limits.get(name, {}) for name, s in services.items() if not s.get("profiles") or name == "cli"]
    assert len(active) == 10
    assert sum(s["cpus"] for s in active) + 1 <= 2
    assert sum(int(s["mem_limit"].rstrip("m")) for s in active) + 1024 + 512 <= 4096


def test_init_aws_state_uses_scram_and_preserves_existing_secrets(tmp_path: Path):
    with pytest.raises(ValueError, match="local shared"):
        init_aws_state(REPO / ".local")

    root = tmp_path / "srv-quant"
    first = init_aws_state(root, tls_domain="quant.example.internal", public_bind="0.0.0.0")
    assert set(first["created"]) == {
        ".env",
        ".local/owner.env",
        ".local/reader.env",
        "init.sql",
        "compose.env",
    }

    owner_env = (root / ".local" / "owner.env").read_text(encoding="utf-8")
    reader_env = (root / ".local" / "reader.env").read_text(encoding="utf-8")
    owner_pw = dict(line.split("=", 1) for line in owner_env.splitlines() if "=" in line)["PGPASSWORD"]
    reader_pw = dict(line.split("=", 1) for line in reader_env.splitlines() if "=" in line)["PGPASSWORD"]
    init_sql = (root / "init.sql").read_text(encoding="utf-8")

    # Cleartext passwords must NEVER appear inside init.sql; only SCRAM-SHA-256 verifiers.
    assert owner_pw not in init_sql
    assert reader_pw not in init_sql
    assert init_sql.count("SCRAM-SHA-256$4096:") == 2
    assert "p1a50_ingestion_watermark" in init_sql

    compose_before = (root / "compose.env").read_text(encoding="utf-8")
    second = init_aws_state(root)
    assert second["created"] == []
    assert (root / "compose.env").read_text(encoding="utf-8") == compose_before
    assert (root / ".local" / "owner.env").read_text(encoding="utf-8") == owner_env


def test_linux_collector_filters_containers_and_writes_exporter_json(tmp_path: Path, monkeypatch):
    stats_sample = "\n".join(
        [
            "aaa111\tquant-aws-web-1\t12.50%\t80.5MiB / 256MiB",
            "bbb222\tquant-aws-prometheus-1\t2.50%\t42.0MiB / 128MiB",
            "ccc333\tadhoc_dbt_worker\t85.00%\t200MiB / 1GiB",
            "ddd444\tlaplaptech-other-1\t99.00%\t900MiB / 2GiB",
        ]
    )
    seen, cores, mem_bytes = parse_stats_output(stats_sample, {"ccc333"}, prefix="quant-aws-")
    assert seen == 3
    assert cores == pytest.approx(1.0)
    assert mem_bytes == int((80.5 + 42.0 + 200.0) * 1024**2)

    def fake_check_output(cmd, **kwargs):
        if "ps" in cmd:
            return "ccc333\n"
        return stats_sample

    monkeypatch.setattr("infra.aws.collector.subprocess.check_output", fake_check_output)
    metrics_dir = tmp_path / "metrics"
    out = sample_once(metrics_dir, tmp_path)
    assert out is not None
    saved = json.loads((metrics_dir / "resources.json").read_text(encoding="utf-8"))
    assert saved["cores"] == pytest.approx(1.0)
    assert saved["bytes"] == mem_bytes
    assert saved["free_bytes"] > 0
    assert saved["timestamp"] > 0


def test_warmup_dashboard_verifies_gzip_and_etag_304():
    etag_val = 'W/"p7-warmup-sha256"'
    gz_body = gzip.compress(json.dumps({"cutoffs": {"hourly": "2026-12-30T00:00:00Z"}, "assets": []}).encode("utf-8"))

    class FakeWebHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def do_GET(self):
            if self.path == "/api/health":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
                return
            if self.path == "/api/dashboard":
                if self.headers.get("If-None-Match") == etag_val:
                    self.send_response(304)
                    self.send_header("ETag", etag_val)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Encoding", "gzip")
                self.send_header("ETag", etag_val)
                self.end_headers()
                self.wfile.write(gz_body)
                return
            self.send_error(404)

    server = HTTPServer(("127.0.0.1", 0), FakeWebHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        res = warmup_dashboard(f"http://127.0.0.1:{port}", timeout_s=5.0)
        assert res["status"] == "warmed"
        assert res["etag"] == etag_val
        assert res["compressed_bytes"] == len(gz_body)
        assert res["cutoffs"]["hourly"] == "2026-12-30T00:00:00Z"
    finally:
        server.shutdown()
        server.server_close()


def test_full_dr_bundle_combines_backup_v2_pg_dump_and_catches_tampering(tmp_path: Path):
    state_root = tmp_path / "aws_state"
    for sub in ("lake/bronze/binance_ohlcv_1d/dt=2026-12-29", "duckdb", "claims/releases/daily/r1"):
        (state_root / sub).mkdir(parents=True)
    (state_root / "lake" / ".lake-id").write_text("aws-lake-uuid-01\n", encoding="utf-8")

    db_path = state_root / "duckdb" / "crypto_quant_gold.duckdb"
    parquet_file = state_root / "lake/bronze/binance_ohlcv_1d/dt=2026-12-29/part-0.parquet"
    with duckdb.connect(str(db_path)) as conn:
        conn.execute("CREATE SCHEMA main_gold")
        conn.execute("CREATE TABLE main_gold.screener_score AS SELECT 'BTC' AS symbol, 1 AS rank")
        conn.execute(f"COPY (SELECT 'BTC' AS symbol, 95000.0 AS close) TO '{parquet_file.as_posix()}' (FORMAT PARQUET)")

    claim_file = state_root / "claims/releases/daily/r1/manifest.json"
    claim_file.write_text('{"format":"parquet_bundle_v1"}', encoding="utf-8")

    def fake_pg_dumper(target: Path) -> None:
        target.write_bytes(PGDUMP_MAGIC + b"\x01\x0e\x00crypto_quant_dev_custom_dump_payload")

    out_dir = tmp_path / "off_vm_backups"
    bundle = create_full_dr_bundle(state_root, out_dir, pg_dumper=fake_pg_dumper)
    snap_dir = Path(bundle["bundle_dir"])
    assert bundle["verified"]["full_lake"] is True
    assert bundle["verified"]["postgres_dump_verified"] is True
    assert bundle["verified"]["claims_verified_files"] == 1

    def failed_dump(_):
        raise RuntimeError("simulated pg_dump failure")

    with pytest.raises(RuntimeError, match="simulated"):
        create_full_dr_bundle(state_root, out_dir, keep_last=1, pg_dumper=failed_dump)
    assert list(out_dir.iterdir()) == [snap_dir]
    assert verify_full_dr_bundle(snap_dir)["postgres_dump_verified"]
    (state_root / ".local").mkdir()
    (state_root / "claims").rename(state_root / ".local/claims")
    updated = create_full_dr_bundle(state_root, out_dir, keep_last=1, pg_dumper=fake_pg_dumper)
    assert not snap_dir.exists()
    assert updated["verified"]["claims_verified_files"] == 1
    snap_dir = Path(updated["bundle_dir"])

    # Corrupt 1 byte in warehouse.dump -> verify_full_dr_bundle must reject immediately.
    dump_file = snap_dir / "warehouse.dump"
    orig = dump_file.read_bytes()
    dump_file.write_bytes(orig[:-1] + bytes([orig[-1] ^ 0xFF]))
    with pytest.raises(ValueError, match="SHA-256"):
        verify_full_dr_bundle(snap_dir)

    # Restore byte -> passes again.
    dump_file.write_bytes(orig)
    assert verify_full_dr_bundle(snap_dir)["postgres_dump_verified"] is True


def test_deploy_rejects_preview_stale_or_untraceable_releases():
    from datetime import UTC, datetime, timedelta
    from infra.aws.ops import check_production_dashboard

    now = datetime(2026, 12, 31, 10, tzinfo=UTC)
    cutoffs = dict.fromkeys(("hourly", "daily", "ops", "history"), now.isoformat())
    payload = dict(preview=False, assets=[1], bars=[1], cutoffs=cutoffs,
                   lineage={s: {"release_id": s, "published_at": now.isoformat()} for s in cutoffs})
    check_production_dashboard(payload, now)
    for invalid in (dict(preview=True), dict(lineage={}), dict(assets=[])):
        with pytest.raises(ValueError):
            check_production_dashboard(payload | invalid, now)
    for hours in (-1, 4):
        with pytest.raises(ValueError, match="hourly"):
            check_production_dashboard(payload | {"cutoffs": cutoffs | {
                "hourly": (now - timedelta(hours=hours)).isoformat()}}, now)


def test_aws_cd_workflow_and_remote_deploy_guardrails():
    wf_path = REPO / ".github" / "workflows" / "deploy-aws.yml"
    script_path = AWS_DIR / "deploy_remote.sh"
    wf = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
    script_raw = script_path.read_bytes()
    script_text = script_raw.decode("utf-8")

    # Never overlap deployments and require verified host keys + CI gate.
    assert wf["concurrency"]["cancel-in-progress"] is False
    on_cfg = wf.get("on") or wf.get(True)
    assert on_cfg["workflow_run"]["workflows"] == ["CI"]
    assert on_cfg["workflow_run"]["branches"] == ["main"]
    wf_raw = wf_path.read_text(encoding="utf-8")
    assert "StrictHostKeyChecking=yes" in wf_raw
    assert "AWS_LIGHTSAIL_SSH_KEY" in wf_raw
    assert "13.232." not in wf_raw and "13.201." not in wf_raw

    # Remote script must use pure LF, lock against overlap, wait for batch, verify health & warmup.
    assert b"\r\n" not in script_raw
    assert "flock -n" in script_text
    assert "com.airflow.project=crypto_quant" in script_text
    assert "/api/health" in script_text
    assert "--retry-all-errors" in script_text
    assert "infra.aws.ops warmup" in script_text
