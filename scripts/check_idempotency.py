"""Verify dbt build idempotency (2 full-refresh + 1 incremental) and manifest integrity."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

REPO = Path(__file__).resolve().parents[1]
DEFAULT_SCHEMAS = ("main_silver", "main_gold", "main_ops")
# SCD2 snapshot timestamps reflect wall-clock build time; compare business columns instead.
DEFAULT_IGNORE_COLUMNS: dict[str, set[str]] = {
    "main_silver.dim_asset": {"valid_from", "valid_to"},
    "main_snapshots.snap_dim_asset": {"dbt_scd_id", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to"},
}


def lake_parquet_hashes(lake_root: Path) -> dict[str, str]:
    """Hash every Parquet file under the Bronze lake to prove read-only stability."""
    bronze = lake_root / "bronze"
    base = bronze if bronze.is_dir() else lake_root
    return {
        p.relative_to(lake_root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(base.rglob("*.parquet"))
    }


def verify_invocation_integrity(
    manifest_path: Path,
    run_results_path: Path,
    *,
    expected_nodes: set[str] | None = None,
    allow_warn: bool = True,
) -> dict[str, Any]:
    """Verify manifest and run_results share invocation_id, node set, and passing outcomes.

    Detects:
      1. invocation_id mismatch between manifest.json and run_results.json
      2. missing expected nodes
      3. node ID swaps that preserve total count
      4. failed, errored, or skipped executions
    """
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    run_results = json.loads(run_results_path.read_text(encoding="utf-8"))

    m_inv = manifest.get("metadata", {}).get("invocation_id")
    r_inv = run_results.get("metadata", {}).get("invocation_id")
    if not m_inv or m_inv != r_inv:
        raise ValueError(f"Invocation ID mismatch: manifest={m_inv!r} vs run_results={r_inv!r}")

    known_ids = (
        set(manifest.get("nodes", {}).keys())
        | set(manifest.get("unit_tests", {}).keys())
        | set(manifest.get("sources", {}).keys())
    )
    results = run_results.get("results", [])
    executed_ids = [r["unique_id"] for r in results]
    if len(executed_ids) != len(set(executed_ids)):
        raise ValueError("Duplicate unique_id entries found in run_results.json")

    executed_set = set(executed_ids)
    unknown = sorted(executed_set - known_ids)
    if unknown:
        raise ValueError(f"run_results contains node IDs absent from manifest: {unknown[:5]}")

    if expected_nodes is not None:
        missing = sorted(expected_nodes - executed_set)
        if missing:
            raise ValueError(f"Expected nodes missing from run_results: {missing[:5]}")

    allowed_statuses = {"success", "pass", "warn"} if allow_warn else {"success", "pass"}
    bad = [
        (r["unique_id"], r.get("status"))
        for r in results
        if r.get("status") not in allowed_statuses
    ]
    if bad:
        raise ValueError(f"Non-passing node outcomes found: {bad[:5]}")

    warn_ids = sorted(r["unique_id"] for r in results if r.get("status") == "warn")
    return {
        "invocation_id": m_inv,
        "executed_count": len(executed_set),
        "warn_count": len(warn_ids),
        "warn_ids": warn_ids,
    }


def _sort_key(row: tuple[Any, ...]) -> tuple[tuple[int, str], ...]:
    parts: list[tuple[int, str]] = []
    for val in row:
        if val is None:
            parts.append((0, ""))
        elif isinstance(val, bool):
            parts.append((1, "1" if val else "0"))
        elif isinstance(val, Decimal):
            norm = val.normalize()
            parts.append((2, "0" if norm == 0 else format(norm, "f")))
        elif isinstance(val, float):
            parts.append((3, "NaN" if math.isnan(val) else f"{val:.12g}"))
        else:
            parts.append((4, str(val)))
    return tuple(parts)


def _values_match(a: Any, b: Any, float_tol: float) -> tuple[bool, float]:
    if a is None and b is None:
        return True, 0.0
    if a is None or b is None:
        return False, float("inf")
    if isinstance(a, float) or isinstance(b, float):
        fa, fb = float(a), float(b)
        if math.isnan(fa) and math.isnan(fb):
            return True, 0.0
        if math.isnan(fa) or math.isnan(fb):
            return False, float("inf")
        diff = abs(fa - fb)
        return diff <= float_tol, diff
    if isinstance(a, Decimal) and isinstance(b, Decimal):
        return a == b, 0.0
    return a == b, 0.0


def compare_duckdb_relations(
    db_a: Path,
    db_b: Path,
    *,
    schemas: tuple[str, ...] = DEFAULT_SCHEMAS,
    float_tol: float = 1e-9,
    ignore_columns: dict[str, set[str]] | None = None,
) -> dict[str, Any]:
    """Compare schemas, column types, row counts, and exact values between two DuckDB files."""
    ignored = DEFAULT_IGNORE_COLUMNS if ignore_columns is None else ignore_columns
    placeholders = ", ".join(["?"] * len(schemas))
    list_sql = (
        f"SELECT table_schema, table_name FROM information_schema.tables "
        f"WHERE table_schema IN ({placeholders}) ORDER BY 1, 2"
    )
    with duckdb.connect(str(db_a), read_only=True) as con_a, duckdb.connect(str(db_b), read_only=True) as con_b:
        con_a.execute("SET TimeZone='UTC'")
        con_b.execute("SET TimeZone='UTC'")
        rels_a = con_a.execute(list_sql, list(schemas)).fetchall()
        rels_b = con_b.execute(list_sql, list(schemas)).fetchall()
        if rels_a != rels_b:
            raise ValueError(f"Relation inventory mismatch: {rels_a} vs {rels_b}")

        summary: dict[str, Any] = {}
        global_max_float_diff = 0.0
        for schema, table in rels_a:
            fqn = f"{schema}.{table}"
            desc_a = [(r[0], r[1]) for r in con_a.execute(f"DESCRIBE {fqn}").fetchall()]
            desc_b = [(r[0], r[1]) for r in con_b.execute(f"DESCRIBE {fqn}").fetchall()]
            if desc_a != desc_b:
                raise ValueError(f"Schema mismatch on {fqn}: {desc_a} vs {desc_b}")

            skip = ignored.get(fqn, set())
            cols = [name for name, _ in desc_a if name not in skip]
            select_sql = f"SELECT {', '.join(cols)} FROM {fqn}"
            rows_a = sorted(con_a.execute(select_sql).fetchall(), key=_sort_key)
            rows_b = sorted(con_b.execute(select_sql).fetchall(), key=_sort_key)
            if len(rows_a) != len(rows_b):
                raise ValueError(f"Row count mismatch on {fqn}: {len(rows_a)} vs {len(rows_b)}")

            rel_max_diff = 0.0
            for idx, (ra, rb) in enumerate(zip(rows_a, rows_b, strict=True)):
                for col, va, vb in zip(cols, ra, rb, strict=True):
                    ok, diff = _values_match(va, vb, float_tol)
                    if not ok:
                        raise ValueError(
                            f"Value drift on {fqn} row {idx} col {col}: {va!r} != {vb!r}"
                        )
                    rel_max_diff = max(rel_max_diff, diff)
            global_max_float_diff = max(global_max_float_diff, rel_max_diff)
            summary[fqn] = {"rows": len(rows_a), "max_float_diff": rel_max_diff}

    return {"relations": summary, "relation_count": len(summary), "max_float_diff": global_max_float_diff}


def _run_dbt_build(
    dbt_bin: str,
    project_dir: Path,
    db_path: Path,
    target_path: Path,
    log_path: Path,
    dbt_vars: dict[str, Any],
    *,
    select: str | None = None,
    full_refresh: bool = False,
) -> subprocess.CompletedProcess[str]:
    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        "dev",
        "--target-path",
        str(target_path),
        "--vars",
        json.dumps(dbt_vars),
    ]
    if select:
        cmd.extend(["--select", select])
    if full_refresh:
        cmd.append("--full-refresh")
    env = {
        **os.environ,
        "DUCKDB_PATH": str(db_path),
        "DBT_LOG_PATH": str(log_path),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "TZ": "UTC",
    }
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=300)
    if result.returncode != 0:
        raise RuntimeError(f"dbt build failed ({cmd}):\n{result.stdout}\n{result.stderr}")
    return result


def run_idempotency_check(
    *,
    lake_root: Path,
    as_of_utc: str,
    project_dir: Path | None = None,
    select: str | None = None,
    schemas: tuple[str, ...] = DEFAULT_SCHEMAS,
    float_tol: float = 1e-9,
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Run two independent full-refresh builds plus one incremental build and assert parity."""
    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if not dbt_bin:
        raise RuntimeError("dbt executable not found on PATH or current Python environment")

    hashes_before = lake_parquet_hashes(lake_root)
    dbt_vars = {"lake_root": lake_root.as_posix(), "as_of_utc": as_of_utc}

    ctx = None
    if work_dir is None:
        ctx = tempfile.TemporaryDirectory(prefix="dbt-idempotency-")
        base = Path(ctx.name)
    else:
        base = work_dir
        base.mkdir(parents=True, exist_ok=True)

    try:
        src_project = project_dir or (REPO / "dbt")
        copied_project = base / "dbt"
        if copied_project.exists():
            shutil.rmtree(copied_project)
        shutil.copytree(
            src_project,
            copied_project,
            ignore=shutil.ignore_patterns("target", "logs", ".user.yml"),
        )

        db_full1 = base / "full1.duckdb"
        db_full2 = base / "full2.duckdb"
        db_inc = base / "inc.duckdb"
        t_full1, t_full2, t_inc = base / "target-full1", base / "target-full2", base / "target-inc"
        logs = base / "logs"

        _run_dbt_build(dbt_bin, copied_project, db_full1, t_full1, logs, dbt_vars, select=select, full_refresh=True)
        _run_dbt_build(dbt_bin, copied_project, db_full2, t_full2, logs, dbt_vars, select=select, full_refresh=True)
        shutil.copy2(db_full1, db_inc)
        _run_dbt_build(dbt_bin, copied_project, db_inc, t_inc, logs, dbt_vars, select=select, full_refresh=False)

        inv_full1 = verify_invocation_integrity(t_full1 / "manifest.json", t_full1 / "run_results.json")
        expected_nodes = {
            r["unique_id"]
            for r in json.loads((t_full1 / "run_results.json").read_text(encoding="utf-8"))["results"]
        }
        inv_full2 = verify_invocation_integrity(
            t_full2 / "manifest.json", t_full2 / "run_results.json", expected_nodes=expected_nodes
        )
        inv_inc = verify_invocation_integrity(
            t_inc / "manifest.json", t_inc / "run_results.json", expected_nodes=expected_nodes
        )

        full_vs_full = compare_duckdb_relations(db_full1, db_full2, schemas=schemas, float_tol=float_tol)
        full_vs_inc = compare_duckdb_relations(db_full1, db_inc, schemas=schemas, float_tol=float_tol)

        hashes_after = lake_parquet_hashes(lake_root)
        if hashes_after != hashes_before:
            raise ValueError("Source lake Parquet checksums changed during read-only dbt idempotency check")

        return {
            "status": "PASS",
            "as_of_utc": as_of_utc,
            "source_parquet_files": len(hashes_before),
            "invocations": {"full_1": inv_full1, "full_2": inv_full2, "incremental": inv_inc},
            "full_vs_full": full_vs_full,
            "full_vs_incremental": full_vs_inc,
        }
    finally:
        if ctx is not None:
            ctx.cleanup()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root", type=Path, required=True)
    parser.add_argument("--as-of-utc", required=True)
    parser.add_argument("--project-dir", type=Path, default=None)
    parser.add_argument("--select", default=None)
    parser.add_argument("--float-tol", type=float, default=1e-9)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)

    report = run_idempotency_check(
        lake_root=args.lake_root.resolve(),
        as_of_utc=args.as_of_utc,
        project_dir=args.project_dir.resolve() if args.project_dir else None,
        select=args.select,
        float_tol=args.float_tol,
    )
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
