"""Read-only pipeline health watchdog for Airflow ops DAG."""
import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb


def _parse_as_of(raw):
    if not raw or not raw.strip():
        return datetime.now(UTC)
    parsed = datetime.fromisoformat(raw.strip())
    if parsed.tzinfo is None:
        raise ValueError("--as-of must include a UTC timezone offset")
    return parsed.astimezone(UTC)


def _quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def inspect_health(duckdb_path, max_lag_hours=3.0, as_of_utc=None):
    now_utc = as_of_utc or datetime.now(UTC)
    db_file = Path(duckdb_path)
    report = {
        "checked_at_utc": now_utc.isoformat(),
        "duckdb_path": str(db_file),
        "max_lag_hours": float(max_lag_hours),
        "status": "degraded",
        "issues": [],
        "summary": None,
        "non_fresh_series": [],
        "audit_tables": {},
    }
    if not db_file.is_file():
        report["issues"].append("missing_duckdb_file")
        return report

    with duckdb.connect(str(db_file), read_only=True) as conn:
        ops_tables = {
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main_ops'"
            ).fetchall()
        }
        required_ops = {"ops_quality_summary", "ops_symbol_freshness"}
        missing_ops = sorted(required_ops - ops_tables)
        if missing_ops:
            report["issues"].append(f"missing_ops_tables={','.join(missing_ops)}")
            return report

        summary_cols = [
            "as_of_dt",
            "evaluated_at_utc",
            "total_assets",
            "ranked_assets",
            "partial_assets",
            "stale_fundamental_assets",
            "fresh_series",
            "warn_series",
            "stale_series",
            "not_configured_series",
            "okx_outliers_total",
            "pipeline_status",
        ]
        rows = conn.execute(
            f"SELECT {', '.join(summary_cols)} FROM main_ops.ops_quality_summary"
        ).fetchall()
        if len(rows) != 1:
            report["issues"].append(f"unexpected_summary_rows={len(rows)}")
            return report

        summary = dict(zip(summary_cols, rows[0], strict=True))
        evaluated_at = summary["evaluated_at_utc"]
        if evaluated_at.tzinfo is None:
            evaluated_at = evaluated_at.replace(tzinfo=UTC)
        else:
            evaluated_at = evaluated_at.astimezone(UTC)
        evaluation_age_hours = round((now_utc - evaluated_at).total_seconds() / 3600.0, 3)

        report["summary"] = {
            "as_of_dt": str(summary["as_of_dt"]) if summary["as_of_dt"] is not None else None,
            "evaluated_at_utc": evaluated_at.isoformat(),
            "evaluation_age_hours": evaluation_age_hours,
            "total_assets": int(summary["total_assets"]),
            "ranked_assets": int(summary["ranked_assets"]),
            "partial_assets": int(summary["partial_assets"]),
            "stale_fundamental_assets": int(summary["stale_fundamental_assets"]),
            "fresh_series": int(summary["fresh_series"]),
            "warn_series": int(summary["warn_series"]),
            "stale_series": int(summary["stale_series"]),
            "not_configured_series": int(summary["not_configured_series"]),
            "okx_outliers_total": int(summary["okx_outliers_total"]),
            "pipeline_status": str(summary["pipeline_status"]),
        }

        non_fresh_rows = conn.execute(
            """
            SELECT symbol, dataset, freshness_status, lag_hours, latest_ts
            FROM main_ops.ops_symbol_freshness
            WHERE is_configured = true AND freshness_status IN ('STALE', 'WARN')
            ORDER BY
                CASE freshness_status WHEN 'STALE' THEN 0 ELSE 1 END,
                lag_hours DESC NULLS FIRST,
                symbol,
                dataset
            """
        ).fetchall()
        report["non_fresh_series"] = [
            {
                "symbol": row[0],
                "dataset": row[1],
                "freshness_status": row[2],
                "lag_hours": int(row[3]) if row[3] is not None else None,
                "latest_ts": row[4].astimezone(UTC).isoformat() if row[4] is not None else None,
            }
            for row in non_fresh_rows
        ]

        audit_names = [
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main_audit' ORDER BY table_name"
            ).fetchall()
        ]
        for table_name in audit_names:
            count = conn.execute(
                f"SELECT count(*) FROM main_audit.{_quote_ident(table_name)}"
            ).fetchone()[0]
            report["audit_tables"][table_name] = int(count)

    issues = report["issues"]
    if report["summary"]["pipeline_status"] != "HEALTHY":
        issues.append(f"pipeline_status={report['summary']['pipeline_status']}")
    if report["summary"]["stale_series"] > 0:
        issues.append(f"stale_series={report['summary']['stale_series']}")
    if evaluation_age_hours > float(max_lag_hours):
        issues.append(f"evaluation_age_hours={evaluation_age_hours}>{float(max_lag_hours)}")
    if evaluation_age_hours < -0.25:
        issues.append(f"future_evaluation_timestamp={evaluation_age_hours}h")

    report["status"] = "healthy" if not issues else "degraded"
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--duckdb-path",
        default=os.environ.get("DUCKDB_PATH", "/data/duckdb/crypto_quant_gold.duckdb"),
    )
    parser.add_argument("--max-lag-hours", type=float, default=3.0)
    parser.add_argument("--as-of", default="")
    args = parser.parse_args(argv)
    if args.max_lag_hours <= 0:
        parser.error("--max-lag-hours must be positive")
    try:
        as_of_utc = _parse_as_of(args.as_of)
    except ValueError as exc:
        parser.error(str(exc))

    report = inspect_health(args.duckdb_path, max_lag_hours=args.max_lag_hours, as_of_utc=as_of_utc)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "healthy" else 2


if __name__ == "__main__":
    raise SystemExit(main())
