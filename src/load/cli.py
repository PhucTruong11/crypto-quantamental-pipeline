"""CLI for PostgreSQL Serving schema migration, WAP publish, rollback, status, and P5-D Outbox ops."""
from __future__ import annotations

import argparse
import json
import os
import sys

from src.load.outbox import (
    DLQ_TOPIC,
    RELEASE_TOPIC,
    consume_release_events,
    outbox_health,
    relay_pending_outbox,
    resolve_dlq_event,
)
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
    pub.add_argument(
        "--claim-check-dir",
        default=os.environ.get("SERVING_CLAIM_CHECK_DIR", ""),
        help="Optional directory to materialize immutable ZSTD Parquet Claim-Check bundles.",
    )
    pub.add_argument(
        "--claim-ttl-hours",
        type=int,
        default=168,
        help="Retention TTL in hours for exported Claim-Check bundles (default: 168).",
    )

    rb = sub.add_parser("rollback", help="Atomically revert active Serving pointer to an earlier release.")
    rb.add_argument("--scope", required=True, choices=["hourly", "daily", "history", "ops"])
    rb.add_argument("--to", dest="target_release_id", default="", help="Explicit target release_id.")
    rb.add_argument("--reason", default="", help="Operator reason recorded in serving_release_events.")
    rb.add_argument(
        "--claim-check-dir",
        default=os.environ.get("SERVING_CLAIM_CHECK_DIR", ""),
        help="Optional Claim-Check root to attach or export bundle for target release.",
    )

    st = sub.add_parser("status", help="Inspect Serving releases and active pointers.")
    st.add_argument("--scope", choices=["hourly", "daily", "history", "ops"], default=None)
    st.add_argument("--limit", type=int, default=20)
    st.add_argument("--role", choices=["reader", "owner"], default="reader")

    rl = sub.add_parser("outbox-relay", help="Relay committed PENDING Serving outbox rows to Kafka.")
    rl.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", ""))
    rl.add_argument("--topic", default=RELEASE_TOPIC)
    rl.add_argument("--max-events", type=int, default=50)
    rl.add_argument(
        "--single-partition",
        action="store_true",
        help="Route all scopes to partition 0 instead of 4-scope partitions (0..3).",
    )

    cs = sub.add_parser("outbox-consume", help="Consume serving.release.v1 events idempotently.")
    cs.add_argument("--group", default="quant-harness-v1", help="Kafka consumer group ID.")
    cs.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", ""))
    cs.add_argument("--topic", default=RELEASE_TOPIC)
    cs.add_argument("--dlq-topic", default=DLQ_TOPIC)
    cs.add_argument(
        "--claim-check-dir",
        default=os.environ.get("SERVING_CLAIM_CHECK_DIR", ""),
        help="Optional Claim-Check root directory for verifying immutable Parquet snapshots.",
    )
    cs.add_argument("--require-claim-check", action="store_true")
    cs.add_argument("--max-messages", type=int, default=20)
    cs.add_argument("--timeout", type=float, default=2.0)

    ost = sub.add_parser("outbox-status", help="Check outbox backlog age SLA and open DLQ pauses.")
    ost.add_argument("--max-pending-age-seconds", type=float, default=900.0)

    dlq = sub.add_parser("outbox-dlq", help="Replay or skip an OPEN consumer DLQ event.")
    dlq.add_argument("--group", required=True, help="Consumer group ID.")
    dlq.add_argument("--event-id", required=True, help="64-char SHA-256 event_id.")
    dlq.add_argument("--action", required=True, choices=["replay", "skip"])
    dlq.add_argument("--reason", default="", help="Required audit reason when --action skip.")
    dlq.add_argument(
        "--claim-check-dir",
        default=os.environ.get("SERVING_CLAIM_CHECK_DIR", ""),
    )
    dlq.add_argument("--require-claim-check", action="store_true")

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
                claim_check_dir=args.claim_check_dir or None,
                claim_ttl_hours=args.claim_ttl_hours,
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
                claim_check_dir=args.claim_check_dir or None,
            )
        print(json.dumps(result, indent=2))
        return 0

    if args.command == "status":
        with connect(args.role) as conn:
            releases = list_releases(conn, scope=args.scope, limit=args.limit)
        print(json.dumps({"releases": releases}, indent=2))
        return 0

    if args.command == "outbox-relay":
        with connect("owner") as conn:
            ensure_serving_schema(conn)
            report = relay_pending_outbox(
                conn,
                bootstrap_servers=args.bootstrap or None,
                topic=args.topic,
                use_scope_partitions=not args.single_partition,
                max_events=args.max_events,
            )
        print(json.dumps(report, indent=2))
        return 0 if report["status"] in {"ok", "busy"} else 2

    if args.command == "outbox-consume":
        with connect("owner") as conn:
            ensure_serving_schema(conn)
            report = consume_release_events(
                conn,
                consumer_group=args.group,
                bootstrap_servers=args.bootstrap or None,
                topic=args.topic,
                dlq_topic=args.dlq_topic,
                claim_root=args.claim_check_dir or None,
                require_claim_check=args.require_claim_check,
                max_messages=args.max_messages,
                poll_timeout_sec=args.timeout,
            )
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "ok" else 2

    if args.command == "outbox-status":
        with connect("owner") as conn:
            ensure_serving_schema(conn)
            report = outbox_health(conn, max_pending_age_seconds=args.max_pending_age_seconds)
        print(json.dumps(report, indent=2))
        return 0 if report["status"] == "healthy" else 2

    if args.command == "outbox-dlq":
        with connect("owner") as conn:
            ensure_serving_schema(conn)
            report = resolve_dlq_event(
                conn,
                consumer_group=args.group,
                event_id=args.event_id,
                action=args.action,
                claim_root=args.claim_check_dir or None,
                require_claim_check=args.require_claim_check,
                reason=args.reason,
            )
        print(json.dumps(report, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
