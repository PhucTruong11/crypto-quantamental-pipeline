"""CLI for PostgreSQL Serving schema migration, WAP publish, rollback, and status."""
from __future__ import annotations

import argparse
import json
import os
import sys

from src.load.wap import (
    connect,
    ensure_serving_schema,
    list_releases,
    publish_scope,
    rollback_scope,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("migrate", help="Apply idempotent Serving DDL migrations as owner.")

    pub = sub.add_parser("publish", help="Write-Audit-Publish DuckDB Gold/Ops into PostgreSQL Serving.")
    pub.add_argument("--scope", required=True, choices=["hourly", "daily", "history", "ops", "all"])
    pub.add_argument(
        "--duckdb-path",
        default=os.environ.get("DUCKDB_PATH", "/data/duckdb/crypto_quant_gold.duckdb"),
    )
    pub.add_argument("--as-of", default="", help="Optional UTC cutoff ISO-8601 timestamp.")
    pub.add_argument("--release-id", default="", help="Optional explicit release_id.")
    pub.add_argument(
        "--state-table-prefix",
        default=os.environ.get("CRYPTO_QUANT_STATE_PREFIX", ""),
        help="Optional ingestion state table prefix for real watermark enrichment.",
    )
    pub.add_argument(
        "--hourly-window-days",
        type=int,
        default=14,
        help="Trailing UTC days published for hourly 1h fact/orderflow tables (0 = all).",
    )
    pub.add_argument("--keep-releases", type=int, default=5, help="Published releases retained per scope.")
    pub.add_argument("--no-ops", action="store_true", help="Skip companion ops publish.")

    rb = sub.add_parser("rollback", help="Atomically revert active Serving pointer to an earlier release.")
    rb.add_argument("--scope", required=True, choices=["hourly", "daily", "history", "ops"])
    rb.add_argument("--to", dest="target_release_id", default="", help="Explicit target release_id.")
    rb.add_argument("--reason", default="", help="Operator reason recorded in serving_release_events.")

    st = sub.add_parser("status", help="Inspect Serving releases and active pointers.")
    st.add_argument("--scope", choices=["hourly", "daily", "history", "ops"], default=None)
    st.add_argument("--limit", type=int, default=20)
    st.add_argument("--role", choices=["reader", "owner"], default="reader")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "migrate":
        with connect("owner") as conn:
            ensure_serving_schema(conn)
        print(json.dumps({"status": "migrated"}, indent=2))
        return 0

    if args.command == "publish":
        with connect("owner") as conn:
            result = publish_scope(
                conn,
                args.duckdb_path,
                args.scope,
                release_id=args.release_id or None,
                as_of_utc=args.as_of or None,
                state_prefix=args.state_table_prefix,
                hourly_window_days=args.hourly_window_days,
                keep_releases=args.keep_releases,
                include_ops=not args.no_ops,
            )
        print(json.dumps(result, indent=2))
        return 0

    if args.command == "rollback":
        with connect("owner") as conn:
            result = rollback_scope(
                conn,
                args.scope,
                target_release_id=args.target_release_id or None,
                reason=args.reason,
            )
        print(json.dumps(result, indent=2))
        return 0

    if args.command == "status":
        with connect(args.role) as conn:
            releases = list_releases(conn, scope=args.scope, limit=args.limit)
        print(json.dumps({"releases": releases}, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
