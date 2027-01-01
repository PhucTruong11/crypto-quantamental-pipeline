"""Storage audit, SHA-256 backup, and isolated restore check for Airflow maintenance DAG."""
import argparse
import hashlib
import json
import os
import shutil
import tempfile
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import yaml

from src.common.config import ROOT


def prune_quarantine(lake_root, *, retention_days=None, now_utc=None):
    """Remove expired quarantine files older than `retention_days` (R19)."""
    if retention_days is None:
        config = yaml.safe_load((ROOT / "config/pipeline.yaml").read_text(encoding="utf8"))
        retention_days = config["thresholds"]["quarantine_retention_days"]
    if type(retention_days) is not int or retention_days < 1:
        raise ValueError("retention_days must be >= 1")
    lake = Path(lake_root)
    qroot = lake / "_quarantine"
    if qroot.is_symlink() or not qroot.is_dir():
        return []
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    cutoff_ts = (ref - timedelta(days=int(retention_days))).timestamp()
    pruned = []
    for path in sorted(qroot.glob("*/*.jsonl.gz")):
        if path.parent.is_symlink() or path.is_symlink() or not path.is_file():
            continue
        if path.stat().st_mtime < cutoff_ts:
            rel = path.relative_to(lake).as_posix()
            path.unlink()
            pruned.append(rel)
    return pruned


def _sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _dir_stats(root):
    if not root.exists():
        return {"exists": False, "files": 0, "bytes": 0}
    files = 0
    total_bytes = 0
    for item in root.rglob("*"):
        if item.is_file():
            files += 1
            total_bytes += item.stat().st_size
    return {"exists": True, "files": files, "bytes": total_bytes}


def _bronze_inventory(lake_root):
    bronze_root = lake_root / "bronze"
    if not bronze_root.exists():
        return []
    entries = []
    for path in sorted(bronze_root.rglob("*.parquet")):
        entries.append(
            {
                "path": path.relative_to(lake_root).as_posix(),
                "bytes": path.stat().st_size,
                "sha256": _sha256(path),
            }
        )
    return entries


def verify_backup_dir(backup_path):
    root = Path(backup_path).resolve()
    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ValueError("Missing backup manifest.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("Empty backup manifest")
    seen = set()
    verified_files = 0
    restored_schemas = {}
    for entry in files:
        relative = Path(entry["relative_path"])
        target = root / relative
        if relative.anchor or ".." in relative.parts or target.resolve() != target or target in seen:
            raise ValueError("Invalid or duplicate backup path")
        seen.add(target)
        if not target.is_file():
            raise ValueError(f"Missing backed-up file: {entry['relative_path']}")
        if _sha256(target) != entry["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {entry['relative_path']}")
        if target.stat().st_size != entry["bytes"]:
            raise ValueError("Backup size mismatch")
        verified_files += 1
        if entry["kind"] == "duckdb":
            with tempfile.TemporaryDirectory() as tmp:
                restored = Path(tmp) / target.name
                shutil.copy2(target, restored)
                with duckdb.connect(str(restored), read_only=True) as conn:
                    rows = conn.execute(
                        "SELECT table_schema, count(*) FROM information_schema.tables "
                        "GROUP BY table_schema ORDER BY table_schema"
                    ).fetchall()
                    restored_schemas = {schema: int(count) for schema, count in rows}
    if not restored_schemas or root / "bronze_inventory.json" not in seen or root / "lake/.lake-id" not in seen:
        raise ValueError("Incomplete backup: need DuckDB, Bronze inventory and lake identity")
    full = manifest.get("version") == 2
    if full:
        lake = root / "lake"
        expected = {p for p in seen if lake in p.parents}
        actual = {p for p in lake.rglob("*") if p.is_file()}
        if (expected != actual or len(actual) != manifest["lake_files"]
                or (lake / ".lake-id").read_text().strip() != manifest["lake_id"]):
            raise ValueError("Incomplete lake backup")
        inventory = json.loads((root / "bronze_inventory.json").read_text(encoding="utf-8"))
        if inventory != _bronze_inventory(lake):
            raise ValueError("Bronze inventory mismatch")
    return {"verified_files": verified_files, "restored_duckdb_schemas": restored_schemas, "full_lake": full}


def run_maintenance(
    lake_root,
    duckdb_path,
    backup_dir,
    *,
    verify_restore=False,
    keep_last=7,
):
    lake = Path(lake_root)
    db_file = Path(duckdb_path)
    backups_root = Path(backup_dir)
    if keep_last < 1 or lake.resolve() in (backups_root.resolve(), *backups_root.resolve().parents):
        raise ValueError("Invalid retention or backup location")
    backups_root.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        lock = lake / ".writer.lock"
        if os.name != "nt" and lock.exists():
            import fcntl
            handle = stack.enter_context(lock.open("rb"))
            fcntl.flock(handle.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        elif os.name == "nt":
            from src.common.lock import project_write_lock
            stack.enter_context(project_write_lock(lake))
        if not (lake / ".lake-id").is_file() or not db_file.is_file() or Path(str(db_file) + ".wal").exists():
            raise ValueError("Need a lake identity and checkpointed DuckDB")
        return _backup(lake, db_file, backups_root, verify_restore, keep_last)


def _backup(lake, db_file, backups_root, verify_restore, keep_last):

    now_utc = datetime.now(UTC)
    stamp = now_utc.strftime("%Y%m%dT%H%M%S%fZ")
    target_dir = backups_root / f".partial_{stamp}"
    target_dir.mkdir(parents=True, exist_ok=False)

    storage = {
        "lake_raw": _dir_stats(lake / "raw"),
        "lake_bronze": _dir_stats(lake / "bronze"),
        "duckdb_bytes": db_file.stat().st_size if db_file.is_file() else 0,
    }
    lake_id_path = lake / ".lake-id"
    lake_id = lake_id_path.read_text(encoding="utf-8").strip() if lake_id_path.is_file() else None

    backed_up = []

    def _copy_artifact(src_path, rel_dest, kind):
        dest = target_dir / rel_dest
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_path, dest)
        backed_up.append(
            {
                "kind": kind,
                "relative_path": Path(rel_dest).as_posix(),
                "bytes": dest.stat().st_size,
                "sha256": _sha256(dest),
            }
        )

    _copy_artifact(db_file, f"duckdb/{db_file.name}", "duckdb")
    for path in sorted(lake.rglob("*")):
        if path.is_symlink():
            raise ValueError("Refusing symlink in lake")
        if path.is_file() and path != lake / ".writer.lock":
            _copy_artifact(path, Path("lake") / path.relative_to(lake), "lake")
    lake_files = len(backed_up) - 1

    inventory = _bronze_inventory(lake)
    inventory_path = target_dir / "bronze_inventory.json"
    inventory_path.write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")
    backed_up.append(
        {
            "kind": "bronze_inventory",
            "relative_path": "bronze_inventory.json",
            "bytes": inventory_path.stat().st_size,
            "sha256": _sha256(inventory_path),
        }
    )

    manifest = {
        "version": 2,
        "lake_files": lake_files,
        "created_at_utc": now_utc.isoformat(),
        "lake_id": lake_id,
        "bronze_parquet_files": len(inventory),
        "storage": storage,
        "files": backed_up,
    }
    (target_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    verification = verify_backup_dir(target_dir) if verify_restore else None

    target_dir = target_dir.rename(backups_root / f"backup_{stamp}")
    existing = sorted(p for p in backups_root.glob("backup_*") if p.is_dir() and not p.is_symlink())
    pruned = []
    if len(existing) > keep_last:
        for old_dir in existing[: len(existing) - keep_last]:
            shutil.rmtree(old_dir)
            pruned.append(old_dir.name)

    return {
        "status": "ok",
        "created_at_utc": now_utc.isoformat(),
        "backup_dir": str(target_dir),
        "lake_id": lake_id,
        "bronze_parquet_files": len(inventory),
        "storage": storage,
        "backed_up_files": len(backed_up),
        "verification": verification,
        "pruned_backups": pruned,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root", default="/data/lake")
    parser.add_argument(
        "--duckdb-path",
        default=os.environ.get("DUCKDB_PATH", "/data/duckdb/crypto_quant_gold.duckdb"),
    )
    parser.add_argument("--backup-dir", default="/data/backups")
    parser.add_argument("--verify-restore", action="store_true")
    parser.add_argument("--keep-last", type=int, default=7)
    parser.add_argument("--quarantine-retention-days", type=int)
    parser.add_argument("--prune-quarantine-only", action="store_true")
    args = parser.parse_args(argv)
    if args.keep_last < 1:
        parser.error("--keep-last must be >= 1")
    try:
        if args.prune_quarantine_only:
            lake = Path(args.lake_root)
            if not (lake / ".lake-id").is_file():
                raise ValueError("Need a lake identity")
            with ExitStack() as stack:
                if os.name == "nt":
                    from src.common.lock import project_write_lock
                    stack.enter_context(project_write_lock(lake))
                else:
                    import fcntl
                    handle = stack.enter_context((lake / ".writer.lock").open("rb"))
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                removed = prune_quarantine(lake, retention_days=args.quarantine_retention_days)
            print(json.dumps({"pruned_quarantine": removed}))
            return 0
        report = run_maintenance(
            args.lake_root,
            args.duckdb_path,
            args.backup_dir,
            verify_restore=args.verify_restore,
            keep_last=args.keep_last,
        )
    except (OSError, ValueError, duckdb.Error) as exc:
        print(json.dumps({"status": "failed", "error": str(exc)}, indent=2))
        return 2
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
