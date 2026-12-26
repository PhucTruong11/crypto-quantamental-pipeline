"""Storage audit, SHA-256 backup, and isolated restore check for Airflow maintenance DAG."""
import argparse
import hashlib
import json
import os
import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import duckdb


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
    manifest_path = Path(backup_path) / "manifest.json"
    if not manifest_path.is_file():
        raise ValueError("Missing backup manifest.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    verified_files = 0
    restored_schemas = {}
    for entry in manifest["files"]:
        target = Path(backup_path) / entry["relative_path"]
        if not target.is_file():
            raise ValueError(f"Missing backed-up file: {entry['relative_path']}")
        if _sha256(target) != entry["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {entry['relative_path']}")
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
    return {"verified_files": verified_files, "restored_duckdb_schemas": restored_schemas}


def run_maintenance(lake_root, duckdb_path, backup_dir, *, verify_restore=False, keep_last=7):
    lake = Path(lake_root)
    db_file = Path(duckdb_path)
    backups_root = Path(backup_dir)
    backups_root.mkdir(parents=True, exist_ok=True)

    now_utc = datetime.now(UTC)
    stamp = now_utc.strftime("%Y%m%dT%H%M%S%fZ")
    target_dir = backups_root / f"backup_{stamp}"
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

    if db_file.is_file():
        _copy_artifact(db_file, f"duckdb/{db_file.name}", "duckdb")
    if lake_id_path.is_file():
        _copy_artifact(lake_id_path, "lake/.lake-id", "lake_id")
    snap_dir = lake / "defillama_snapshots"
    if snap_dir.is_dir():
        for marker in sorted(snap_dir.glob("*.json")):
            _copy_artifact(marker, f"lake/defillama_snapshots/{marker.name}", "defillama_marker")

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
        "created_at_utc": now_utc.isoformat(),
        "lake_id": lake_id,
        "bronze_parquet_files": len(inventory),
        "storage": storage,
        "files": backed_up,
    }
    (target_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    verification = verify_backup_dir(target_dir) if verify_restore else None

    existing = sorted(p for p in backups_root.glob("backup_*") if p.is_dir())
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
    args = parser.parse_args(argv)
    if args.keep_last < 1:
        parser.error("--keep-last must be >= 1")
    try:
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
