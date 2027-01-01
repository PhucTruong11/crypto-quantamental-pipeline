"""Operational CLI for P7 AWS 0.01 single-VM Linux packaging: init, warm-up, full-stack DR backup & verify.

Never touches local shared airflow-platform, laplaptech_pipeline, or root .local/ credentials.
"""
from __future__ import annotations

import argparse
from base64 import b64encode
from datetime import UTC, datetime
import gzip
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

from src.ops.maintenance import _sha256, run_maintenance, verify_backup_dir

REPO = Path(__file__).resolve().parents[2]
PGDUMP_MAGIC = b"PGDMP"


def scram_sha256_verifier(password: str, *, iterations: int = 4096) -> str:
    """Build a PostgreSQL SCRAM-SHA-256 verifier so init.sql never stores cleartext passwords."""
    salt = secrets.token_bytes(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    client_key = hmac.digest(salted, b"Client Key", "sha256")
    stored_key = hashlib.sha256(client_key).digest()
    server_key = hmac.digest(salted, b"Server Key", "sha256")
    b64 = lambda raw: b64encode(raw).decode("ascii")  # noqa: E731
    return f"SCRAM-SHA-256${iterations}:{b64(salt)}${b64(stored_key)}:{b64(server_key)}"


def _write_if_missing(path: Path, content: str, *, mode: int = 0o600) -> bool:
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
        if os.name != "nt":
            os.chmod(tmp_name, mode)
        if path.exists():
            return False
        os.replace(tmp_name, path)
        return True
    finally:
        Path(tmp_name).unlink(missing_ok=True)


def init_aws_state(
    state_root: Path,
    *,
    tls_domain: str = "localhost",
    allow_cidrs: str = "127.0.0.1/32 ::1/128",
    public_bind: str = "127.0.0.1",
    http_port: int = 8088,
    https_port: int = 8443,
    docker_gid: int = 0,
) -> dict[str, object]:
    """Initialize isolated P7 AWS 0.01 state directory without overwriting existing secrets."""
    root = state_root.resolve()
    if root == (REPO / ".local").resolve():
        raise ValueError("Refusing to initialize directly inside local shared .local directory")
    root.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        os.chmod(root, 0o700)

    for sub in (".local", "lake", "duckdb", "backups", "metrics"):
        sub_path = root / sub
        sub_path.mkdir(parents=True, exist_ok=True)
        if os.name != "nt":
            os.chmod(sub_path, 0o755 if sub == "metrics" else 0o700)

    created: list[str] = []
    if _write_if_missing(root / ".env", (REPO / ".env.example").read_text(encoding="utf-8"), mode=0o600):
        created.append(".env")

    role_verifiers: dict[str, str] = {}
    for kind, conn_limit in (("owner", 6), ("reader", 4)):
        env_file = root / ".local" / f"{kind}.env"
        if env_file.exists():
            cfg = dict(
                line.split("=", 1)
                for line in env_file.read_text(encoding="utf-8").splitlines()
                if "=" in line and not line.startswith("#")
            )
            password = cfg["PGPASSWORD"]
        else:
            password = secrets.token_urlsafe(32)
            body = (
                "PGHOST=warehouse\n"
                "PGPORT=5432\n"
                "PGDATABASE=crypto_quant_dev\n"
                f"PGUSER=crypto_quant_{kind}\n"
                f"PGPASSWORD={password}\n"
            )
            if _write_if_missing(env_file, body, mode=0o600):
                created.append(f".local/{kind}.env")
        role_verifiers[kind] = scram_sha256_verifier(password)

    ddl = [
        f"CREATE ROLE crypto_quant_owner LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 6 PASSWORD '{role_verifiers['owner']}';",
        f"CREATE ROLE crypto_quant_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 4 PASSWORD '{role_verifiers['reader']}';",
        "CREATE DATABASE crypto_quant_dev OWNER crypto_quant_owner TEMPLATE template0;",
        r"\connect crypto_quant_dev",
        "REVOKE ALL ON DATABASE crypto_quant_dev FROM PUBLIC;",
        "GRANT CONNECT ON DATABASE crypto_quant_dev TO crypto_quant_reader;",
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
        "SET ROLE crypto_quant_owner;",
        "CREATE SCHEMA state AUTHORIZATION crypto_quant_owner;",
        "CREATE SCHEMA serving AUTHORIZATION crypto_quant_owner;",
        "REVOKE ALL ON SCHEMA state, serving FROM PUBLIC;",
        "GRANT USAGE ON SCHEMA serving TO crypto_quant_reader;",
        "ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO crypto_quant_reader;",
    ]
    for sql_file in sorted((REPO / "sql" / "state").glob("*.sql")):
        ddl.append(sql_file.read_text(encoding="utf-8").replace("{prefix}", "p1a50_"))

    if _write_if_missing(root / "init.sql", "\n".join(ddl) + "\n", mode=0o600):
        created.append("init.sql")

    compose_env = (
        f"AWS_STATE_ROOT={root.as_posix()}\n"
        f"AWS_META_PASS={secrets.token_hex(32)}\n"
        f"AWS_PG_PASS={secrets.token_hex(32)}\n"
        f"AWS_API_SECRET={secrets.token_hex(32)}\n"
        f"AWS_JWT_SECRET={secrets.token_hex(32)}\n"
        f"AWS_GRAFANA_USER=quant_admin\n"
        f"AWS_GRAFANA_PASSWORD={secrets.token_urlsafe(24)}\n"
        f"AWS_TLS_DOMAIN={tls_domain}\n"
        f"AWS_ALLOW_CIDRS={allow_cidrs}\n"
        f"AWS_PUBLIC_BIND={public_bind}\n"
        f"AWS_HTTP_PORT={http_port}\n"
        f"AWS_HTTPS_PORT={https_port}\n"
        f"AWS_DOCKER_GID={docker_gid}\n"
    )
    if _write_if_missing(root / "compose.env", compose_env, mode=0o600):
        created.append("compose.env")

    # Linux bind mounts retain host numeric ownership. Keep secrets private.
    if os.name == "posix" and os.geteuid() == 0:
        for rel in (".env", ".local/owner.env", ".local/reader.env", "lake", "duckdb", "backups"):
            os.chown(root / rel, 10001, 10001, follow_symlinks=False)
        os.chown(root / "init.sql", 999, 999, follow_symlinks=False)

    return {"state_root": root.as_posix(), "created": created}


def check_production_dashboard(payload, now):
    if payload.get("preview") is not False or not payload.get("assets") or not payload.get("bars"):
        raise ValueError("Expected non-empty PostgreSQL Serving snapshot")
    for scope, hours in (("daily", 30), ("hourly", 3), ("ops", 3), ("history", 54)):
        release = payload.get("lineage", {}).get(scope, {})
        if not release.get("release_id") or not release.get("published_at"):
            raise ValueError(f"Missing release evidence: {scope}")
        cutoff = datetime.fromisoformat(payload["cutoffs"][scope])
        if cutoff.tzinfo is None or not -900 <= (now - cutoff).total_seconds() <= hours * 3600:
            raise ValueError(f"Invalid Serving cutoff: {scope}")


def warmup_dashboard(base_url: str = "http://127.0.0.1:3001", *, timeout_s: float = 30.0,
                     require_fresh: bool = False) -> dict[str, object]:
    """Wait for /api/health, prime P6 release-keyed gzip cache, and verify Weak ETag 304."""
    base = base_url.rstrip("/")
    deadline = time.monotonic() + timeout_s
    last_err = "health check timed out"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"{base}/api/health", timeout=5) as resp:
                if resp.status == 200:
                    break
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(1.0)
    else:
        raise RuntimeError(f"Web service not healthy at {base}/api/health: {last_err}")

    t0 = time.monotonic()
    req = urllib.request.Request(f"{base}/api/dashboard", headers={"Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=max(10.0, timeout_s)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Unexpected status on warm-up read: {resp.status}")
        etag = resp.headers.get("ETag", "").strip()
        encoding = resp.headers.get("Content-Encoding", "").lower()
        raw = resp.read()
    cold_ms = round((time.monotonic() - t0) * 1000.0, 2)
    body_bytes = gzip.decompress(raw) if encoding == "gzip" else raw
    payload = json.loads(body_bytes.decode("utf-8"))
    if not isinstance(payload, dict) or "cutoffs" not in payload:
        raise ValueError("Dashboard response missing required cutoffs metadata")
    if require_fresh:
        check_production_dashboard(payload, datetime.now(UTC))
    if not etag:
        raise ValueError("Dashboard response missing ETag header")

    t1 = time.monotonic()
    req_304 = urllib.request.Request(
        f"{base}/api/dashboard",
        headers={"Accept-Encoding": "gzip", "If-None-Match": etag},
    )
    try:
        with urllib.request.urlopen(req_304, timeout=10.0) as resp2:
            status_second = resp2.status
    except urllib.error.HTTPError as err:
        if err.code != 304:
            raise
        status_second = 304
    etag_ms = round((time.monotonic() - t1) * 1000.0, 2)
    if status_second != 304:
        raise RuntimeError(f"Expected HTTP 304 on ETag revalidation, got {status_second}")

    return {
        "status": "warmed",
        "cold_ms": cold_ms,
        "etag_304_ms": etag_ms,
        "compressed_bytes": len(raw),
        "json_bytes": len(body_bytes),
        "etag": etag,
        "cutoffs": payload["cutoffs"],
    }


def _dump_postgres_to_file(
    dump_path: Path,
    *,
    warehouse_container: str = "quant-aws-warehouse-1",
    db_name: str = "crypto_quant_dev",
    db_user: str = "crypto_quant_owner",
) -> None:
    cmd = ["docker", "exec", "-i", warehouse_container, "pg_dump", "-U", db_user, "-Fc", db_name]
    with dump_path.open("wb") as out:
        proc = subprocess.run(cmd, stdout=out, stderr=subprocess.PIPE, check=False)
    if proc.returncode != 0:
        dump_path.unlink(missing_ok=True)
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"pg_dump failed ({proc.returncode}): {err}")


def create_full_dr_bundle(
    state_root: Path,
    bundle_parent: Path,
    *,
    warehouse_container: str = "quant-aws-warehouse-1",
    keep_last: int = 7,
    pg_dumper=None,
) -> dict[str, object]:
    """Create an off-VM ready DR bundle combining Backup v2 (lake + DuckDB) + PostgreSQL custom dump."""
    root = state_root.resolve()
    out_parent = bundle_parent.resolve()
    for source in ("lake", "duckdb", "claims", ".local"):
        if out_parent.is_relative_to((root / source).resolve()):
            raise ValueError(f"DR bundle directory must not be inside {source}/")

    if keep_last < 1:
        raise ValueError("Invalid retention")
    out_parent.mkdir(parents=True, exist_ok=True)
    # Isolate Backup v2 rotation until the PostgreSQL dump and claims verify.
    with tempfile.TemporaryDirectory(dir=out_parent, prefix=".dr-") as staging:
        maint = run_maintenance(
            root / "lake", root / "duckdb" / "crypto_quant_gold.duckdb", Path(staging),
            verify_restore=True, keep_last=1,
        )
        snap = Path(maint["backup_dir"])
        result = _finish_bundle(root, snap, warehouse_container, pg_dumper)
        final = snap.rename(out_parent / snap.name)
    result["bundle_dir"] = final.as_posix()
    previous = sorted(p for p in out_parent.glob("backup_*") if p != final and not p.is_symlink()
                      and (p / "aws_dr_manifest.json").is_file())
    for old in previous[:max(0, len(previous) + 1 - keep_last)]:
        shutil.rmtree(old)
    return result


def _finish_bundle(root, snap_dir, warehouse_container, pg_dumper):
    dump_path = snap_dir / "warehouse.dump"
    dumper = pg_dumper or (lambda target: _dump_postgres_to_file(target, warehouse_container=warehouse_container))
    dumper(dump_path)

    if not dump_path.is_file() or dump_path.stat().st_size < len(PGDUMP_MAGIC):
        raise ValueError("PostgreSQL dump is missing or empty")
    with dump_path.open("rb") as handle:
        if handle.read(len(PGDUMP_MAGIC)) != PGDUMP_MAGIC:
            raise ValueError("warehouse.dump is not a valid PostgreSQL custom-format archive (PGDMP)")

    claims_entries: list[dict[str, object]] = []
    claims_src = root / ".local" / "claims"
    legacy = root / "claims"
    if claims_src.exists() and legacy.exists():
        raise ValueError("Ambiguous claims roots")
    if not claims_src.exists():
        claims_src = legacy
    if claims_src.is_symlink():
        raise ValueError("Refusing symlink in claims")
    if claims_src.is_dir():
        claims_dst = snap_dir / "claims"
        for src_file in sorted(claims_src.rglob("*")):
            if src_file.is_symlink():
                raise ValueError("Refusing symlink in claims")
            if not src_file.is_file():
                continue
            rel = src_file.relative_to(claims_src)
            dst_file = claims_dst / rel
            dst_file.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_file, dst_file)
            claims_entries.append(
                {
                    "relative_path": (Path("claims") / rel).as_posix(),
                    "bytes": dst_file.stat().st_size,
                    "sha256": _sha256(dst_file),
                }
            )

    dr_manifest = {
        "schema": "aws_dr_bundle_v1",
        "created_at_utc": datetime.now(UTC).isoformat(),
        "maintenance_backup": snap_dir.name,
        "postgres_dump": {
            "relative_path": "warehouse.dump",
            "bytes": dump_path.stat().st_size,
            "sha256": _sha256(dump_path),
        },
        "claims_files": claims_entries,
    }
    (snap_dir / "aws_dr_manifest.json").write_text(json.dumps(dr_manifest, indent=2), encoding="utf-8")
    verified = verify_full_dr_bundle(snap_dir)
    return {"bundle_dir": snap_dir.as_posix(), "dr_manifest": dr_manifest, "verified": verified}


def verify_full_dr_bundle(bundle_dir: Path) -> dict[str, object]:
    """Verify Backup v2 (lake + DuckDB) plus PostgreSQL dump and optional Claim-Check files."""
    snap = Path(bundle_dir).resolve()
    dr_file = snap / "aws_dr_manifest.json"
    if dr_file.is_symlink() or not dr_file.is_file():
        raise ValueError("Missing aws_dr_manifest.json")
    dr = json.loads(dr_file.read_text(encoding="utf-8"))
    if dr.get("schema") != "aws_dr_bundle_v1":
        raise ValueError("Unsupported DR manifest schema")

    v2_res = verify_backup_dir(snap)

    pg_meta = dr["postgres_dump"]
    rel_pg = Path(pg_meta["relative_path"])
    pg_target = snap / rel_pg
    if rel_pg.anchor or ".." in rel_pg.parts or pg_target.resolve() != pg_target or not pg_target.is_file():
        raise ValueError("Invalid or missing PostgreSQL dump path")
    if pg_target.stat().st_size != pg_meta["bytes"] or _sha256(pg_target) != pg_meta["sha256"]:
        raise ValueError("PostgreSQL dump SHA-256 or byte size mismatch")
    with pg_target.open("rb") as handle:
        if handle.read(len(PGDUMP_MAGIC)) != PGDUMP_MAGIC:
            raise ValueError("Corrupted PostgreSQL custom dump header")

    claims_checked = 0
    for entry in dr.get("claims_files", []):
        rel_c = Path(entry["relative_path"])
        c_target = snap / rel_c
        if rel_c.anchor or ".." in rel_c.parts or c_target.resolve() != c_target or not c_target.is_file():
            raise ValueError(f"Invalid or missing claims file: {entry['relative_path']}")
        if c_target.stat().st_size != entry["bytes"] or _sha256(c_target) != entry["sha256"]:
            raise ValueError(f"Claims SHA-256 mismatch for {entry['relative_path']}")
        claims_checked += 1

    return {
        **v2_res,
        "postgres_dump_verified": True,
        "postgres_dump_bytes": pg_meta["bytes"],
        "claims_verified_files": claims_checked,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="Create isolated AWS 0.01 state directory, SCRAM init.sql and compose.env")
    p_init.add_argument("--root", type=Path, required=True)
    p_init.add_argument("--domain", default="localhost")
    p_init.add_argument("--allow-cidrs", default="127.0.0.1/32 ::1/128")
    p_init.add_argument("--public-bind", default="127.0.0.1")
    p_init.add_argument("--http-port", type=int, default=8088)
    p_init.add_argument("--https-port", type=int, default=8443)
    p_init.add_argument("--docker-gid", type=int, default=0)

    p_warm = sub.add_parser("warmup", help="Prime P6 release-keyed cache and confirm Weak ETag 304")
    p_warm.add_argument("--url", default="http://127.0.0.1:3001")
    p_warm.add_argument("--require-fresh", action="store_true")
    p_warm.add_argument("--timeout", type=float, default=30.0)

    p_bak = sub.add_parser("backup", help="Create full DR bundle (Backup v2 lake+DuckDB + pg_dump)")
    p_bak.add_argument("--root", type=Path, required=True)
    p_bak.add_argument("--out", type=Path, required=True)
    p_bak.add_argument("--warehouse-container", default="quant-aws-warehouse-1")
    p_bak.add_argument("--keep-last", type=int, default=7)

    p_ver = sub.add_parser("verify-backup", help="Verify full DR bundle SHA-256 integrity")
    p_ver.add_argument("--bundle", type=Path, required=True)

    args = parser.parse_args()
    if args.cmd == "init":
        res = init_aws_state(
            args.root,
            tls_domain=args.domain,
            allow_cidrs=args.allow_cidrs,
            public_bind=args.public_bind,
            http_port=args.http_port,
            https_port=args.https_port,
            docker_gid=args.docker_gid,
        )
    elif args.cmd == "warmup":
        res = warmup_dashboard(args.url, timeout_s=args.timeout, require_fresh=args.require_fresh)
    elif args.cmd == "backup":
        res = create_full_dr_bundle(
            args.root,
            args.out,
            warehouse_container=args.warehouse_container,
            keep_last=args.keep_last,
        )
    else:
        res = verify_full_dr_bundle(args.bundle)
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
