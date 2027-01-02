"""Write-Audit-Publish (WAP) engine for PostgreSQL Serving."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Context, Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb

from src.common.config import ROOT, identifier
from src.load.outbox import (
    enqueue_outbox_event,
    export_claim_check_from_pg,
    needs_bundle,
    protected_outbox_releases,
    write_claim_check_bundle,
)
from src.load.tables import SPECS_BY_SCOPE, ServingTableSpec
from src.ops.quality_governance import evaluate_accuracy, evaluate_quality_gate

try:
    from infra.runtime.db import connect
except ModuleNotFoundError as exc:
    if exc.name not in {"infra", "infra.runtime"}:
        raise
    from db import connect  # Runtime container exposes /app/db.py.

__all__ = [
    "AuditFailedError",
    "ReleaseCollisionError",
    "StaleReleaseError",
    "connect",
    "ensure_serving_schema",
    "list_releases",
    "prune_releases",
    "publish_scope",
    "rollback_scope",
]

RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{1,95}$")
ADVISORY_LOCK_KEY = "crypto_quant:serving_publish"
VALID_SCOPES = ("hourly", "daily", "history", "ops")
MAX_DASHBOARD_ASSETS = 100
MAX_DASHBOARD_DAILY_BARS = 730 * 100
MAX_DASHBOARD_HISTORY_ROWS = 9000
MAX_DASHBOARD_OPS_ROWS = 500
_DEC_CTX_50 = Context(prec=50)


class StaleReleaseError(ValueError):
    """Raised when attempting to publish an older or already-superseded release."""


class ReleaseCollisionError(ValueError):
    """Raised when reusing a published release_id with different data or metadata."""


class AuditFailedError(ValueError):
    """Raised when staged Serving rows fail two-way or cross-table audit checks."""


@dataclass(frozen=True)
class ExtractedTable:
    spec: ServingTableSpec
    rows: list[tuple[Any, ...]]
    row_count: int
    control_sums: dict[str, Decimal | None]
    min_time: Any
    max_time: Any
    max_close_time: datetime | None
    table_digest: str


@dataclass(frozen=True)
class ScopePayload:
    scope: str
    as_of_utc: datetime
    explicit_as_of: bool
    tables: dict[str, ExtractedTable]
    checksum_sha256: str


def _validate_release_id(release_id: str) -> str:
    if not RELEASE_ID_RE.fullmatch(release_id):
        raise ValueError(f"Invalid release_id format: {release_id!r}")
    return release_id


def _parse_utc(raw: str | datetime | None) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            raise ValueError("Timestamp must include timezone info")
        return raw.astimezone(UTC)
    text = raw.strip()
    if not text:
        return None
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp must include a UTC timezone offset")
    return parsed.astimezone(UTC)


def _normalize_value(val: Any, col: str, table: str) -> Any:
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, Decimal):
        if not val.is_finite():
            raise AuditFailedError(f"Non-finite Decimal in {table}.{col}")
        return val
    if isinstance(val, float):
        if not math.isfinite(val):
            raise AuditFailedError(f"Non-finite float in {table}.{col}")
        return val
    if isinstance(val, datetime):
        if val.tzinfo is None:
            return val.replace(tzinfo=UTC)
        return val.astimezone(UTC)
    if isinstance(val, list):
        return [_normalize_value(item, col, table) for item in val]
    return val


def _canonical_token(val: Any) -> str:
    if val is None:
        return "\x00"
    if isinstance(val, bool):
        return "T" if val else "F"
    if isinstance(val, Decimal):
        norm = val.normalize(_DEC_CTX_50)
        if norm == 0:
            return "D:0"
        return "D:" + format(norm, "f")
    if isinstance(val, float):
        return "F:" + repr(float(val))
    if isinstance(val, datetime):
        return "TS:" + val.astimezone(UTC).isoformat()
    if isinstance(val, date):
        return "DT:" + val.isoformat()
    if isinstance(val, list):
        return "[" + ",".join(_canonical_token(item) for item in val) + "]"
    return "S:" + str(val)


def _duckdb_table_exists(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
        [schema, table],
    ).fetchone()
    return row is not None


def _pg_table_exists(pg_conn, qualified: str) -> bool:
    return pg_conn.execute("SELECT to_regclass(%s) IS NOT NULL", (qualified,)).fetchone()[0]


def ensure_serving_schema(pg_conn) -> None:
    """Apply idempotent Serving DDL migrations in sorted order."""
    pg_conn.execute("SET TIME ZONE 'UTC'")
    sql_dir = ROOT / "sql" / "serving"
    migration_files = sorted(sql_dir.glob("*.sql"))
    if not migration_files:
        raise RuntimeError(f"No Serving SQL migrations found in {sql_dir}")
    with pg_conn.transaction():
        for path in migration_files:
            pg_conn.execute(path.read_text(encoding="utf-8"))


def _acquire_lock(pg_conn) -> None:
    locked = pg_conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (ADVISORY_LOCK_KEY,)
    ).fetchone()[0]
    if not locked:
        raise RuntimeError("Another Crypto Serving publisher owns the advisory lock")


def _release_lock(pg_conn) -> None:
    pg_conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (ADVISORY_LOCK_KEY,))


def _load_ingestion_watermarks(pg_conn, state_prefix: str) -> dict[tuple[str, str], tuple[datetime, str]]:
    prefix = identifier(state_prefix) if state_prefix else ""
    table = f"state.{prefix}ingestion_watermark"
    if not _pg_table_exists(pg_conn, table):
        return {}
    rows = pg_conn.execute(
        f"SELECT dataset, symbol, last_bar_ts, status FROM {table}"
    ).fetchall()
    return {
        (dataset, symbol): (last_bar_ts.astimezone(UTC), status)
        for dataset, symbol, last_bar_ts, status in rows
    }


def _validate_market_row(table, row, columns):
    """Reject impossible values before staging. Missing flow is distinct from zero."""
    volume = row[columns["quote_asset_volume"]]
    trades = row[columns["number_of_trades"]]
    if table == "feature_orderflow_1h":
        net = row[columns["net_taker_flow_usd"]]
        sold = row[columns["taker_sell_quote_vol"]]
        if row[columns["is_missing"]] is True:
            if any(v is not None for v in (volume, trades, net, sold, row[columns["taker_buy_ratio"]])):
                raise AuditFailedError(f"{table}: missing candle carries market values")
            return
        # abs(Decimal) can round DECIMAL(38,18) at the default context precision.
        if isinstance(net, Decimal):
            net = net.copy_abs()
        elif net is not None:
            net = abs(net)
        if volume is not None and ((net is not None and net > volume)
                                   or (sold is not None and not 0 <= sold <= volume)):
            raise AuditFailedError(f"{table}: invalid taker volume")
    else:
        o, h, low, c, base = (row[columns[k]] for k in ("open", "high", "low", "close", "volume"))
        if (None in (o, h, low, c, base) or base < 0 or not 0 < low <= min(o, c) <= max(o, c) <= h):
            raise AuditFailedError(f"{table}: invalid OHLC or base volume")
    if volume is None or volume < 0 or trades is None or trades < 0:
        raise AuditFailedError(f"{table}: invalid quote volume or trade count")
    if "taker_buy_ratio" in columns:
        ratio = row[columns["taker_buy_ratio"]]
        if ratio is not None and (volume == 0 or not 0 <= ratio <= 1):
            raise AuditFailedError(f"{table}: invalid taker buy ratio")


def _extract_table(
    duck_conn: duckdb.DuckDBPyConnection,
    spec: ServingTableSpec,
    *,
    hourly_window_days: int,
    watermarks: dict[tuple[str, str], tuple[datetime, str]] | None = None,
) -> ExtractedTable:
    exists = _duckdb_table_exists(duck_conn, spec.duckdb_schema, spec.duckdb_table)
    if not exists:
        if spec.required:
            raise AuditFailedError(
                f"Required DuckDB source table missing: {spec.duckdb_schema}.{spec.duckdb_table}"
            )
        return ExtractedTable(
            spec=spec,
            rows=[],
            row_count=0,
            control_sums={col: None for col in spec.control_sum_columns},
            min_time=None,
            max_time=None,
            max_close_time=None,
            table_digest=hashlib.sha256(f"{spec.name}:0\n".encode()).hexdigest(),
        )

    if spec.name == "pipeline_health":
        raw_rows = duck_conn.execute(
            """
            SELECT dataset, symbol, sector, is_configured,
                   latest_ts, latest_ingested_at, lag_hours, freshness_status, evaluated_at_utc
            FROM main_ops.ops_symbol_freshness
            ORDER BY dataset, symbol
            """
        ).fetchall()
        wm = watermarks or {}
        raw_transformed = []
        for (
            dataset, symbol, sector, is_configured,
            latest_ts, latest_ingested_at, lag_hours, freshness_status, evaluated_at_utc,
        ) in raw_rows:
            wm_entry = wm.get((dataset, symbol))
            watermark_utc = wm_entry[0] if wm_entry else None
            wm_status = wm_entry[1] if wm_entry else None
            run_status = "STALE" if (wm_status == "stale" and freshness_status == "FRESH") else freshness_status
            raw_transformed.append((
                dataset,
                symbol,
                sector,
                is_configured,
                watermark_utc,
                latest_ts,
                latest_ingested_at,
                lag_hours,
                freshness_status,
                run_status,
                evaluated_at_utc,
            ))
    elif spec.custom_sql:
        raw_transformed = duck_conn.execute(spec.custom_sql).fetchall()
    else:
        col_sql = ", ".join(spec.columns)
        source_rel = f"{spec.duckdb_schema}.{spec.duckdb_table}"
        where_clause = ""
        if spec.name in {"fact_price_1h", "feature_orderflow_1h"} and hourly_window_days > 0:
            days = int(hourly_window_days)
            where_clause = (
                f" WHERE bar_ts > (SELECT max(bar_ts) FROM {source_rel}) - INTERVAL '{days} days'"
            )
        order_clause = f" ORDER BY {', '.join(spec.pk)}" if spec.pk else ""
        raw_transformed = duck_conn.execute(
            f"SELECT {col_sql} FROM {source_rel}{where_clause}{order_clause}"
        ).fetchall()

    col_index = {c: i for i, c in enumerate(spec.columns)}
    pk_indices = [col_index[c] for c in spec.pk]
    sum_indices = [(c, col_index[c]) for c in spec.control_sum_columns]
    time_idx = col_index[spec.time_column] if spec.time_column else None
    close_idx = col_index[spec.close_time_column] if spec.close_time_column else None

    rows: list[tuple[Any, ...]] = []
    seen_pks: set[tuple[Any, ...]] = set()
    sums: dict[str, Decimal | None] = {c: None for c in spec.control_sum_columns}
    min_time = None
    max_time = None
    max_close_time: datetime | None = None
    digest = hashlib.sha256()
    digest.update(f"{spec.name}:{len(raw_transformed)}\n".encode())

    for raw_row in raw_transformed:
        norm_row = tuple(
            _normalize_value(val, spec.columns[i], spec.name) for i, val in enumerate(raw_row)
        )
        if pk_indices:
            key = tuple(norm_row[i] for i in pk_indices)
            if any(v is None for v in key):
                raise AuditFailedError(f"NULL primary key detected in {spec.name}: {key}")
            if key in seen_pks:
                raise AuditFailedError(f"Duplicate primary key detected in {spec.name}: {key}")
            seen_pks.add(key)

        if spec.name in {"fact_price_1h", "fact_price_daily", "feature_orderflow_1h"}:
            _validate_market_row(spec.name, norm_row, col_index)

        if spec.name == "feature_orderflow_daily":
            profile = norm_row[col_index["net_by_hour"]]
            if not isinstance(profile, list) or len(profile) != 24:
                raise AuditFailedError(
                    f"Invalid net_by_hour length in {spec.name}: expected 24"
                )

        for col_name, idx in sum_indices:
            val = norm_row[idx]
            if val is not None:
                dec_val = val if isinstance(val, Decimal) else Decimal(str(val))
                sums[col_name] = (
                    dec_val if sums[col_name] is None else _DEC_CTX_50.add(sums[col_name], dec_val)
                )

        if time_idx is not None:
            tval = norm_row[time_idx]
            if tval is not None:
                if min_time is None or tval < min_time:
                    min_time = tval
                if max_time is None or tval > max_time:
                    max_time = tval

        if close_idx is not None:
            cval = norm_row[close_idx]
            if cval is not None and (max_close_time is None or cval > max_close_time):
                max_close_time = cval

        digest.update(("|".join(_canonical_token(v) for v in norm_row) + "\n").encode())
        rows.append(norm_row)

    return ExtractedTable(
        spec=spec,
        rows=rows,
        row_count=len(rows),
        control_sums=sums,
        min_time=min_time,
        max_time=max_time,
        max_close_time=max_close_time,
        table_digest=digest.hexdigest(),
    )


def _derive_as_of_utc(scope: str, tables: dict[str, ExtractedTable]) -> datetime:
    if scope == "hourly":
        ts = tables["asset_baseline_7d"].max_time or tables["feature_orderflow_1h"].max_time
        if not isinstance(ts, datetime):
            raise AuditFailedError("Cannot derive hourly as_of_utc from empty hourly Gold tables")
        return ts.astimezone(UTC)
    if scope == "daily":
        close_ts = tables["fact_price_daily"].max_close_time
        if isinstance(close_ts, datetime):
            return close_ts.astimezone(UTC)
        max_dt = tables["fact_price_daily"].max_time
        if isinstance(max_dt, date):
            return datetime(max_dt.year, max_dt.month, max_dt.day, 23, 59, 59, tzinfo=UTC)
        raise AuditFailedError("Cannot derive daily as_of_utc from empty fact_price_daily")
    if scope == "history":
        max_dt = tables["fact_defillama_history"].max_time
        if isinstance(max_dt, date):
            return datetime(max_dt.year, max_dt.month, max_dt.day, 23, 59, 59, tzinfo=UTC)
        raise AuditFailedError("Cannot derive history as_of_utc from empty fact_defillama_history")
    if scope == "ops":
        ts = tables["ops_quality_summary"].max_time or tables["pipeline_health"].max_time
        if not isinstance(ts, datetime):
            raise AuditFailedError("Cannot derive ops as_of_utc from empty ops tables")
        return ts.astimezone(UTC)
    raise ValueError(f"Unsupported scope: {scope}")


def extract_scope_payload(
    duckdb_path: str | Path,
    scope: str,
    *,
    as_of_utc: datetime | str | None = None,
    hourly_window_days: int = 14,
    watermarks: dict[tuple[str, str], tuple[datetime, str]] | None = None,
) -> ScopePayload:
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope: {scope}")
    if hourly_window_days < 0:
        raise ValueError("hourly_window_days must be non-negative")
    db_file = Path(duckdb_path)
    if not db_file.is_file():
        raise FileNotFoundError(f"DuckDB catalog not found: {db_file}")

    parsed_as_of = _parse_utc(as_of_utc)
    with duckdb.connect(str(db_file), read_only=True, config={"threads": 1}) as duck_conn:
        duck_conn.execute("SET TimeZone='UTC'")
        extracted: dict[str, ExtractedTable] = {}
        for spec in SPECS_BY_SCOPE[scope]:
            extracted[spec.name] = _extract_table(
                duck_conn,
                spec,
                hourly_window_days=hourly_window_days,
                watermarks=watermarks,
            )

    derived = _derive_as_of_utc(scope, extracted)
    effective_as_of = parsed_as_of or derived

    scope_hasher = hashlib.sha256()
    scope_hasher.update(f"scope={scope}\n".encode())
    for spec in SPECS_BY_SCOPE[scope]:
        et = extracted[spec.name]
        scope_hasher.update(f"{spec.name}:{et.row_count}:{et.table_digest}\n".encode())

    return ScopePayload(
        scope=scope,
        as_of_utc=effective_as_of,
        explicit_as_of=parsed_as_of is not None,
        tables=extracted,
        checksum_sha256=scope_hasher.hexdigest(),
    )


def _default_release_id(payload: ScopePayload) -> str:
    stamp = payload.as_of_utc.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{payload.scope}-{stamp}-{payload.checksum_sha256[:12]}"


def _get_current_release(pg_conn, scope: str) -> dict[str, Any] | None:
    row = pg_conn.execute(
        """
        SELECT r.release_id, r.scope, r.as_of_utc, r.status, r.checksum_sha256,
               r.published_at, r.published_seq, r.row_counts
        FROM state.serving_active_release a
        JOIN state.serving_releases r ON r.release_id = a.release_id
        WHERE a.scope = %s
        """,
        (scope,),
    ).fetchone()
    if row is None:
        return None
    return {
        "release_id": row[0],
        "scope": row[1],
        "as_of_utc": row[2].astimezone(UTC),
        "status": row[3],
        "checksum_sha256": row[4],
        "published_at": row[5].astimezone(UTC) if row[5] else None,
        "published_seq": row[6],
        "row_counts": row[7],
    }


def _check_monotonic_and_idempotency(
    pg_conn, payload: ScopePayload, release_id: str
) -> str:
    """Return 'stage' or 'already_published', or raise on stale/colliding release."""
    current = _get_current_release(pg_conn, payload.scope)
    existing = pg_conn.execute(
        """
        SELECT scope, as_of_utc, status, checksum_sha256, published_seq
        FROM state.serving_releases
        WHERE release_id = %s
        """,
        (release_id,),
    ).fetchone()

    if existing is not None:
        ex_scope, ex_as_of, ex_status, ex_checksum, _ = existing
        ex_as_of_utc = ex_as_of.astimezone(UTC)
        if ex_scope != payload.scope:
            raise ReleaseCollisionError(
                f"release_id {release_id!r} belongs to scope {ex_scope!r}, not {payload.scope!r}"
            )
        if ex_status == "PUBLISHED":
            if ex_checksum != payload.checksum_sha256 or ex_as_of_utc != payload.as_of_utc:
                raise ReleaseCollisionError(
                    f"Published release_id {release_id!r} already exists with different payload/metadata"
                )
            if current and current["release_id"] == release_id:
                return "already_published"
            raise StaleReleaseError(
                f"Release {release_id!r} was already superseded by {current['release_id'] if current else None!r}; "
                "use rollback to revert"
            )
        if ex_status == "ROLLED_BACK":
            raise StaleReleaseError(
                f"Release {release_id!r} was rolled back and cannot be republished"
            )
        # STAGED or FAILED: safe retry will clean partial rows and restage.

    if current is not None and payload.as_of_utc < current["as_of_utc"]:
        raise StaleReleaseError(
            f"Refusing to publish older {payload.scope} release "
            f"({payload.as_of_utc.isoformat()} < current {current['as_of_utc'].isoformat()})"
        )

    return "stage"


def _clear_staged_rows(pg_conn, scope: str, release_id: str) -> None:
    with pg_conn.transaction():
        for spec in SPECS_BY_SCOPE[scope]:
            pg_conn.execute(f"DELETE FROM {spec.pg_table} WHERE release_id = %s", (release_id,))


def _stage_payload(
    pg_conn,
    payload: ScopePayload,
    release_id: str,
    *,
    duckdb_path: str,
    source_hourly_release_id: str | None,
    fail_after_table: str | None = None,
) -> None:
    # Persist STAGED release header first so any downstream write/audit failure is recorded.
    with pg_conn.transaction():
        pg_conn.execute(
            """
            INSERT INTO state.serving_releases (
                release_id, scope, as_of_utc, status, checksum_sha256,
                source_hourly_release_id, duckdb_path, row_counts, audit_report, error_message
            ) VALUES (%s, %s, %s, 'STAGED', %s, %s, %s, '{}'::jsonb, '{}'::jsonb, NULL)
            ON CONFLICT (release_id) DO UPDATE SET
                as_of_utc = EXCLUDED.as_of_utc,
                status = 'STAGED',
                checksum_sha256 = EXCLUDED.checksum_sha256,
                source_hourly_release_id = EXCLUDED.source_hourly_release_id,
                duckdb_path = EXCLUDED.duckdb_path,
                row_counts = '{}'::jsonb,
                audit_report = '{}'::jsonb,
                error_message = NULL
            """,
            (
                release_id,
                payload.scope,
                payload.as_of_utc,
                payload.checksum_sha256,
                source_hourly_release_id,
                duckdb_path,
            ),
        )

    _clear_staged_rows(pg_conn, payload.scope, release_id)

    for spec in SPECS_BY_SCOPE[payload.scope]:
        extracted = payload.tables[spec.name]
        if extracted.rows:
            cols = ("release_id", *spec.columns)
            col_sql = ", ".join(cols)
            with pg_conn.transaction(), pg_conn.cursor() as cur:
                with cur.copy(f"COPY {spec.pg_table} ({col_sql}) FROM STDIN") as copy:
                    for row in extracted.rows:
                        copy.write_row((release_id, *row))
        if fail_after_table and spec.name == fail_after_table:
            raise RuntimeError(f"Injected mid-publish failure after staging {spec.name}")


def _verify_recovered_gaps(pg_conn, scope, rid, state_prefix):
    """Record the first audited active release containing each recovered candle."""
    if scope not in {"hourly", "daily"}:
        return
    gaps = f"state.{identifier(state_prefix) if state_prefix else ''}known_gaps"
    if not pg_conn.execute("SELECT to_regclass(%s)", (gaps,)).fetchone()[0]:
        return
    fact = "serving.fact_price_1h" if scope == "hourly" else "serving.fact_price_daily"
    interval = "1h" if scope == "hourly" else "1d"
    price = "p.close" if scope == "hourly" else "CASE WHEN g.venue='okx' THEN p.okx_close ELSE p.close END"
    venues = ["binance"] if scope == "hourly" else ["binance", "okx"]
    pg_conn.execute(
        f"""UPDATE {gaps} g
            SET detail = g.detail || jsonb_build_object(
                'recovery', 'SERVING_VERIFIED', 'verified_release_id', a.release_id,
                'verified_at', now(), 'verified_close', {price})
            FROM {fact} p, state.serving_active_release a
            WHERE a.scope=%s AND a.release_id=%s AND g.status='RESOLVED'
              AND g.detail->>'recovery'='BRONZE_RECOVERED'
              AND g.interval=%s AND g.venue=ANY(%s)
              AND g.dataset = g.venue || '_ohlcv_' || g.interval
              AND p.symbol=g.symbol AND p.bar_ts=g.bar_ts AND ({price}) > 0""",
        (scope, rid, interval, venues),
    )


# Before ANALYZE, a new release can be estimated at one row on both sides.
# Keep the lookup correlated on the full unique key to avoid rescanning the
# whole flow release per price. The primary key guarantees at most one match.
_HOURLY_FLOW_MISMATCHES = """
    SELECT p.symbol, count(*)
    FROM state.serving_fact_price_1h p
    LEFT JOIN LATERAL (
        SELECT symbol, is_missing, quote_asset_volume
        FROM state.serving_feature_orderflow_1h
        WHERE release_id = p.release_id AND symbol = p.symbol AND bar_ts = p.bar_ts
        LIMIT 1
    ) f ON true
    WHERE p.release_id=%s AND (f.symbol IS NULL OR
        (NOT f.is_missing AND f.quote_asset_volume IS DISTINCT FROM p.quote_asset_volume))
    GROUP BY p.symbol
"""


def _market_gate(pg_conn, payload, rid, *, state_prefix: str = ""):
    # Staged rows are isolated. Compare the actual data with the cohort window,
    # active universe, previous release, and open Gap Registry entries (R23).
    hourly = payload.scope == "hourly"
    name = "fact_price_1h" if hourly else "fact_price_daily"
    dataset_name = "binance_ohlcv_1h" if hourly else "binance_ohlcv_1d"
    table = payload.tables[name]
    rel = table.spec.pg_table
    step = 3600 if hourly else 86400
    if any(row[table.spec.columns.index("bar_ts")].timestamp() % step for row in table.rows):
        raise AuditFailedError(f"{name}: timestamp outside UTC grid")
    missing = pg_conn.execute(f"""
        WITH bounds AS (
            SELECT symbol, min(bar_ts) lo, max(bar_ts) hi, count(*) n
            FROM {rel} WHERE release_id=%s GROUP BY symbol
        )
        SELECT symbol,
               (extract(epoch from max(hi) over () - min(lo) over ())/%s)::int + 1 - n AS gap,
               min(lo) over () AS cohort_lo,
               max(hi) over () AS cohort_hi
        FROM bounds
    """, (rid, step)).fetchall()
    gaps = [{"symbol": sym, "missing": int(n)} for sym, n, _, _ in missing if n and int(n) > 0]
    cohort_lo = missing[0][2] if missing else None
    cohort_hi = missing[0][3] if missing else None
    present = {symbol for symbol, _, _, _ in missing}
    old = pg_conn.execute(f"SELECT DISTINCT symbol FROM serving.{name}").fetchall()
    expected_syms = set(present) | {sym for sym, in old}
    if not hourly:
        active_rows = pg_conn.execute(
            "SELECT symbol FROM state.serving_screener_score WHERE release_id=%s AND is_active",
            (rid,),
        ).fetchall()
        expected_syms |= {sym for sym, in active_rows}
    else:
        baseline_rows = pg_conn.execute(
            "SELECT symbol FROM state.serving_asset_baseline_7d WHERE release_id=%s",
            (rid,),
        ).fetchall()
        expected_syms |= {sym for sym, in baseline_rows}
    gaps.extend({"symbol": sym, "missing": 1} for sym in sorted(expected_syms - present))

    # Cross-check open Gap Registry entries within the Serving window (catches boundary gaps too).
    gaps_table = f"state.{identifier(state_prefix) if state_prefix else ''}known_gaps"
    if cohort_lo is not None and cohort_hi is not None:
        has_gap_tbl = bool(
            pg_conn.execute("SELECT to_regclass(%s) IS NOT NULL", (gaps_table,)).fetchone()[0]
        )
        if has_gap_tbl:
            already = {g["symbol"] for g in gaps}
            open_rows = pg_conn.execute(
                f"""SELECT symbol, count(*) FROM {gaps_table}
                    WHERE dataset=%s AND status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW')
                      AND bar_ts >= %s AND bar_ts <= %s
                    GROUP BY symbol""",
                (dataset_name, cohort_lo, cohort_hi),
            ).fetchall()
            for sym, cnt in open_rows:
                expected_syms.add(sym)
                if sym not in already:
                    gaps.append({"symbol": sym, "missing": int(cnt)})
                    already.add(sym)

    bad_flow: list[tuple[str, int]] = []
    if hourly:
        bad_flow = pg_conn.execute(_HOURLY_FLOW_MISMATCHES, (rid,)).fetchall()
        gaps.extend({"symbol": s, "missing": n} for s, n in bad_flow)
    revisions = pg_conn.execute(f"""
        SELECT n.symbol, n.bar_ts FROM {rel} n
        JOIN serving.{name} o USING (symbol,bar_ts)
        WHERE n.release_id=%s AND
          (n.open,n.high,n.low,n.close,n.volume,n.quote_asset_volume,n.number_of_trades)
           IS DISTINCT FROM
          (o.open,o.high,o.low,o.close,o.volume,o.quote_asset_volume,o.number_of_trades)
        ORDER BY 1,2
    """, (rid,)).fetchall()
    accuracy = evaluate_accuracy(
        (dict(zip(table.spec.columns, row, strict=True)) for row in table.rows),
        now_utc=datetime.now(UTC),
    )
    all_symbols = expected_syms
    degraded_symbols = sorted({g["symbol"] for g in gaps})
    total_symbols = len(all_symbols)
    healthy_symbols = max(0, total_symbols - len(degraded_symbols))
    coverage_pct = round(100.0 * healthy_symbols / total_symbols, 2) if total_symbols else 100.0
    symbol_coverage = {
        "healthy_symbols": healthy_symbols,
        "total_symbols": total_symbols,
        "coverage_pct": coverage_pct,
        "degraded_symbols": degraded_symbols,
        "benchmark_ok": (True if hourly else "BTC" not in degraded_symbols),
        "consistency_ok": not bad_flow,
    }
    gate = evaluate_quality_gate(
        scope=payload.scope, accuracy_result=accuracy,
        completeness_result={"passed": not gaps, "counts": {"missing": sum(g["missing"] for g in gaps)},
                             "missing_keys": gaps},
        late_revisions=[{"symbol": s, "bar_ts": t.isoformat()} for s, t in revisions],
        symbol_coverage=symbol_coverage,
    )
    if not gate["publish_allowed"]:
        raise AuditFailedError(str([i.summary for i in gate["incidents"]]))
    health_summary = {
        "publish_health": gate["publish_health"],
        "healthy_symbols": healthy_symbols,
        "total_symbols": total_symbols,
        "coverage_pct": coverage_pct,
        "degraded_symbols": degraded_symbols,
    }
    return [i.to_dict() for i in gate["incidents"]], health_summary


def _observe_btc(pg_conn):
    # Called after the pointer transaction while the WAP advisory lock is still held.
    # Retrying the same release must not change availability or create duplicate revisions.
    pg_conn.execute("""
        WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at)
        INSERT INTO state.btc_hourly_revisions
            (release_id,bar_ts,received_at,available_at,open,close,quote_volume,taker_buy_quote)
        SELECT a.release_id,p.bar_ts,greatest(p._ingested_at,f._ingested_at),observed.at,
               p.open,p.close,p.quote_asset_volume,p.quote_asset_volume-f.taker_sell_quote_vol
        FROM serving.fact_price_1h p
        JOIN serving.feature_orderflow_1h f USING(symbol,bar_ts)
        CROSS JOIN observed
        JOIN state.serving_active_release a ON a.scope='hourly'
        LEFT JOIN LATERAL (
            SELECT * FROM state.btc_hourly_revisions v
            WHERE v.bar_ts=p.bar_ts ORDER BY revision_id DESC LIMIT 1
        ) prev ON true
        WHERE p.symbol='BTC' AND NOT f.is_missing AND
          (prev.open,prev.close,prev.quote_volume,prev.taker_buy_quote)
           IS DISTINCT FROM
          (p.open,p.close,p.quote_asset_volume,p.quote_asset_volume-f.taker_sell_quote_vol)
    """)


def _audit_staged_payload(
    pg_conn, payload: ScopePayload, release_id: str, *, state_prefix: str = ""
) -> dict[str, Any]:
    """Run two-way count/sum/boundary reconciliation and cross-table invariants inside Postgres."""
    errors: list[str] = []
    table_stats: dict[str, dict[str, Any]] = {}
    columns = set(pg_conn.execute(
        "SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='serving'"
    ).fetchall())
    absent = [{"view": spec.name, "column": col}
              for spec in SPECS_BY_SCOPE[payload.scope] for col in spec.columns
              if (spec.name, col) not in columns]
    contract = evaluate_quality_gate(scope=payload.scope, schema_result={
        "passed": not absent, "breaking_changes": absent,
    })
    if not contract["publish_allowed"]:
        raise AuditFailedError(f"Missing Serving columns: {absent[:5]}")

    for spec in SPECS_BY_SCOPE[payload.scope]:
        extracted = payload.tables[spec.name]
        select_exprs = ["count(*)"]
        for col in spec.control_sum_columns:
            select_exprs.append(f"sum({col})")
        if spec.time_column:
            select_exprs.append(f"min({spec.time_column})")
            select_exprs.append(f"max({spec.time_column})")
        if spec.close_time_column:
            select_exprs.append(f"max({spec.close_time_column})")

        row = pg_conn.execute(
            f"SELECT {', '.join(select_exprs)} FROM {spec.pg_table} WHERE release_id = %s",
            (release_id,),
        ).fetchone()

        idx = 0
        pg_count = int(row[idx])
        idx += 1
        if pg_count != extracted.row_count:
            errors.append(
                f"{spec.name}: row count mismatch (pg={pg_count} != duckdb={extracted.row_count})"
            )
        if spec.required and pg_count == 0:
            errors.append(f"{spec.name}: required table is empty")

        pg_sums: dict[str, str | None] = {}
        for col in spec.control_sum_columns:
            pg_val = row[idx]
            idx += 1
            src_val = extracted.control_sums[col]
            if pg_val != src_val:
                errors.append(
                    f"{spec.name}.{col}: control sum mismatch (pg={pg_val} != duckdb={src_val})"
                )
            pg_sums[col] = str(pg_val) if pg_val is not None else None

        pg_min_t = pg_max_t = None
        if spec.time_column:
            pg_min_t, pg_max_t = row[idx], row[idx + 1]
            idx += 2
            if isinstance(pg_min_t, datetime):
                pg_min_t = pg_min_t.astimezone(UTC)
            if isinstance(pg_max_t, datetime):
                pg_max_t = pg_max_t.astimezone(UTC)
            if pg_min_t != extracted.min_time or pg_max_t != extracted.max_time:
                errors.append(
                    f"{spec.name}: time bounds mismatch "
                    f"(pg=[{pg_min_t}, {pg_max_t}] != duckdb=[{extracted.min_time}, {extracted.max_time}])"
                )

        if spec.close_time_column:
            pg_max_close = row[idx]
            idx += 1
            if pg_max_close is not None:
                pg_max_close = pg_max_close.astimezone(UTC)
                if payload.explicit_as_of and pg_max_close > payload.as_of_utc:
                    errors.append(
                        f"{spec.name}: unclosed/future candle close_time "
                        f"{pg_max_close.isoformat()} > as_of_utc {payload.as_of_utc.isoformat()}"
                    )

        table_stats[spec.name] = {
            "rows": pg_count,
            "control_sums": pg_sums,
            "min_time": pg_min_t.isoformat() if hasattr(pg_min_t, "isoformat") else pg_min_t,
            "max_time": pg_max_t.isoformat() if hasattr(pg_max_t, "isoformat") else pg_max_t,
        }

    # Cross-table invariants matching dashboard/data.py:validate() and domain contracts.
    if payload.scope == "daily":
        max_price_day = pg_conn.execute(
            "SELECT max(bar_date) FROM state.serving_fact_price_daily WHERE release_id = %s",
            (release_id,),
        ).fetchone()[0]
        if max_price_day is None:
            errors.append("fact_price_daily has NULL max(bar_date)")
        else:
            for tbl in (
                "state.serving_screener_score",
                "state.serving_insight_sector",
                "state.serving_fact_sector_correlation",
                "state.serving_fact_sector_corr_matrix",
            ):
                bad_days = pg_conn.execute(
                    f"SELECT count(*) FROM {tbl} WHERE release_id = %s AND as_of_dt <> %s",
                    (release_id, max_price_day),
                ).fetchone()[0]
                if bad_days > 0:
                    errors.append(
                        f"{tbl}: {bad_days} rows have as_of_dt <> fact_price_daily max(bar_date)={max_price_day}"
                    )

            future_fund = pg_conn.execute(
                """
                SELECT count(*) FROM state.serving_screener_score
                WHERE release_id = %s AND fundamental_snapshot_dt IS NOT NULL
                  AND fundamental_snapshot_dt > as_of_dt
                """,
                (release_id,),
            ).fetchone()[0]
            if future_fund > 0:
                errors.append(f"screener_score: {future_fund} rows have fundamental_snapshot_dt > as_of_dt")

            active_assets = pg_conn.execute(
                "SELECT count(*) FROM state.serving_screener_score WHERE release_id = %s AND is_active",
                (release_id,),
            ).fetchone()[0]
            if active_assets == 0 or active_assets > MAX_DASHBOARD_ASSETS:
                errors.append(f"screener_score: invalid active asset count {active_assets}")

            window_bars = pg_conn.execute(
                """
                SELECT count(*) FROM state.serving_fact_price_daily
                WHERE release_id = %s AND bar_date >= %s::date - 729
                """,
                (release_id, max_price_day),
            ).fetchone()[0]
            if window_bars > MAX_DASHBOARD_DAILY_BARS:
                errors.append(f"fact_price_daily: 730d window exceeds dashboard limit ({window_bars})")

            bad_hourly_days = pg_conn.execute(
                """
                SELECT count(*) FROM state.serving_feature_orderflow_daily
                WHERE release_id = %s AND (bar_date > %s OR array_length(net_by_hour, 1) <> 24)
                """,
                (release_id, max_price_day),
            ).fetchone()[0]
            if bad_hourly_days > 0:
                errors.append(f"feature_orderflow_daily: {bad_hourly_days} invalid rows")

    elif payload.scope == "hourly":
        max_flow = pg_conn.execute(
            "SELECT max(bar_ts) FROM state.serving_feature_orderflow_1h WHERE release_id = %s",
            (release_id,),
        ).fetchone()[0]
        max_base = pg_conn.execute(
            "SELECT max(as_of_bar_ts) FROM state.serving_asset_baseline_7d WHERE release_id = %s",
            (release_id,),
        ).fetchone()[0]
        if max_flow is None or max_base is None or max_flow != max_base:
            errors.append(
                f"hourly cross-table mismatch: feature_orderflow_1h max={max_flow} vs asset_baseline_7d max={max_base}"
            )

    elif payload.scope == "history":
        history_rows = table_stats["fact_defillama_history"]["rows"]
        if history_rows == 0 or history_rows > MAX_DASHBOARD_HISTORY_ROWS:
            errors.append(f"fact_defillama_history row count out of bounds: {history_rows}")
        max_metric_date = payload.tables["fact_defillama_history"].max_time
        if isinstance(max_metric_date, date) and payload.explicit_as_of:
            closed_boundary = datetime(
                max_metric_date.year, max_metric_date.month, max_metric_date.day, 23, 59, 59, tzinfo=UTC
            )
            if closed_boundary > payload.as_of_utc:
                errors.append(
                    f"fact_defillama_history: open/future UTC metric_date {max_metric_date.isoformat()} "
                    f"exceeds as_of_utc {payload.as_of_utc.isoformat()}"
                )

    elif payload.scope == "ops":
        summary_rows = table_stats["ops_quality_summary"]["rows"]
        health_rows = table_stats["pipeline_health"]["rows"]
        if summary_rows != 1:
            errors.append(f"ops_quality_summary must have exactly 1 row, got {summary_rows}")
        if health_rows == 0 or health_rows > MAX_DASHBOARD_OPS_ROWS:
            errors.append(f"pipeline_health row count out of bounds: {health_rows}")

    if errors:
        raise AuditFailedError("; ".join(errors))

    incidents, health_summary = (
        _market_gate(pg_conn, payload, release_id, state_prefix=state_prefix)
        if payload.scope in {"hourly", "daily"}
        else ([], {"publish_health": "HEALTHY", "coverage_pct": 100.0, "degraded_symbols": []})
    )
    return {
        "scope": payload.scope,
        "checksum_sha256": payload.checksum_sha256,
        "tables": table_stats,
        "quality_incidents": incidents,
        "publish_health": health_summary["publish_health"],
        "coverage_summary": health_summary,
        "status": "passed",
    }


def _mark_failed(pg_conn, release_id: str, exc: Exception) -> None:
    msg = f"{type(exc).__name__}: {str(exc)[:300]}"
    try:
        with pg_conn.transaction():
            pg_conn.execute(
                """
                UPDATE state.serving_releases
                SET status = 'FAILED', error_message = %s
                WHERE release_id = %s AND status = 'STAGED'
                """,
                (msg, release_id),
            )
    except Exception:
        pass


def prune_releases(pg_conn, scope: str, *, keep_releases: int = 5) -> list[str]:
    """Delete expired historical releases while always keeping active and immediate rollback releases."""
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope: {scope}")
    keep = max(int(keep_releases), 2)
    deleted: list[str] = []
    with pg_conn.transaction():
        current = pg_conn.execute(
            "SELECT release_id FROM state.serving_active_release WHERE scope = %s",
            (scope,),
        ).fetchone()
        protected: set[str] = set()
        if current:
            protected.add(current[0])

        published_ids = [
            row[0]
            for row in pg_conn.execute(
                """
                SELECT release_id FROM state.serving_releases
                WHERE scope = %s AND status = 'PUBLISHED'
                ORDER BY published_seq DESC NULLS LAST, created_at DESC
                """,
                (scope,),
            ).fetchall()
        ]
        protected.update(published_ids[:keep])

        # Also keep the latest 5 failed/rolled-back records for operational forensics.
        recent_other = [
            row[0]
            for row in pg_conn.execute(
                """
                SELECT release_id FROM state.serving_releases
                WHERE scope = %s AND status IN ('FAILED', 'ROLLED_BACK')
                ORDER BY created_at DESC
                LIMIT 5
                """,
                (scope,),
            ).fetchall()
        ]
        protected.update(recent_other)
        if scope == "hourly":
            # ON DELETE SET NULL would otherwise erase the Daily publication context
            # within hours. Retain references only while their Daily release is kept.
            protected.update(row[0] for row in pg_conn.execute("""
                SELECT DISTINCT source_hourly_release_id FROM state.serving_releases
                WHERE scope = 'daily' AND source_hourly_release_id IS NOT NULL
            """))
        protected.update(protected_outbox_releases(pg_conn, scope))

        candidates = [
            row[0]
            for row in pg_conn.execute(
                """
                SELECT release_id FROM state.serving_releases
                WHERE scope = %s AND status <> 'STAGED'
                """,
                (scope,),
            ).fetchall()
        ]
        for rid in candidates:
            if rid in protected:
                continue
            pg_conn.execute("DELETE FROM state.serving_releases WHERE release_id = %s", (rid,))
            deleted.append(rid)
    return deleted


def _claim_directory(directory: str | Path | None) -> Path | None:
    directory = directory or os.getenv("SERVING_CLAIM_CHECK_DIR", "").strip()
    if not directory and os.getenv("SERVING_SELECTIVE_CLAIMS") == "1":
        raise ValueError("Selective claims require a claim directory")
    return Path(directory) if directory else None


def publish_scope(
    pg_conn,
    duckdb_path: str | Path,
    scope: str,
    *,
    release_id: str | None = None,
    as_of_utc: datetime | str | None = None,
    state_prefix: str = "",
    hourly_window_days: int = 14,
    replay_symbols: list[str] | None = None,
    keep_releases: int = 5,
    include_ops: bool = True,
    claim_check_dir: str | Path | None = None,
    claim_ttl_hours: int = 168,
    fail_after_table: str | None = None,
) -> dict[str, Any]:
    """Execute Write-Audit-Publish for scope ('hourly', 'daily', 'history', 'ops', or 'all')."""
    effective_claim_dir = _claim_directory(claim_check_dir)
    if scope not in (*VALID_SCOPES, "all"):
        raise ValueError(f"Unsupported scope: {scope}")
    if release_id is not None:
        if scope == "all":
            raise ValueError("Explicit --release-id cannot be combined with --scope all")
        _validate_release_id(release_id)

    pg_conn.execute("SET TIME ZONE 'UTC'")
    _acquire_lock(pg_conn)
    try:
        ensure_serving_schema(pg_conn)
        watermarks = _load_ingestion_watermarks(pg_conn, state_prefix)

        if scope == "all":
            target_scopes = ["hourly", "daily"]
            with duckdb.connect(str(duckdb_path), read_only=True, config={"threads": 1}) as dcon:
                if _duckdb_table_exists(dcon, "main_gold", "fact_defillama_history"):
                    has_history_rows = dcon.execute(
                        "SELECT count(*) FROM main_gold.fact_defillama_history"
                    ).fetchone()[0] > 0
                    if has_history_rows:
                        target_scopes.append("history")
        else:
            target_scopes = [scope]
        # Build list of (payload, release_id, is_companion_ops)
        plans: list[tuple[ScopePayload, str, bool]] = []
        skipped_ops_reason: str | None = None

        for target in target_scopes:
            payload = extract_scope_payload(
                duckdb_path,
                target,
                as_of_utc=as_of_utc,
                hourly_window_days=hourly_window_days,
                watermarks=watermarks if target == "ops" else None,
            )
            if replay_symbols is not None:
                fact = payload.tables["fact_price_1h" if target == "hourly" else "fact_price_daily"]
                required = {row[0] for row in pg_conn.execute(
                    f"SELECT DISTINCT symbol FROM serving.{fact.spec.name}"
                ).fetchall()}
                if (required | set(replay_symbols)) - {row[0] for row in fact.rows}:
                    raise AuditFailedError("Replay would omit active or requested symbols")
            rid = release_id if (release_id and len(target_scopes) == 1) else _default_release_id(payload)
            plans.append((payload, rid, False))

        if include_ops and scope not in {"ops", "history"}:
            with duckdb.connect(str(duckdb_path), read_only=True, config={"threads": 1}) as dcon:
                has_ops = (
                    _duckdb_table_exists(dcon, "main_ops", "ops_symbol_freshness")
                    and _duckdb_table_exists(dcon, "main_ops", "ops_quality_summary")
                )
            if has_ops:
                ops_payload = extract_scope_payload(
                    duckdb_path,
                    "ops",
                    as_of_utc=None,
                    hourly_window_days=hourly_window_days,
                    watermarks=watermarks,
                )
                current_ops = _get_current_release(pg_conn, "ops")
                if current_ops and ops_payload.as_of_utc < current_ops["as_of_utc"]:
                    skipped_ops_reason = (
                        f"ops_older_than_current ({ops_payload.as_of_utc.isoformat()} < "
                        f"{current_ops['as_of_utc'].isoformat()})"
                    )
                else:
                    ops_rid = _default_release_id(ops_payload)
                    plans.append((ops_payload, ops_rid, True))

        # Pre-check monotonicity and idempotency before staging any table.
        to_stage: list[tuple[ScopePayload, str, bool]] = []
        already_published: dict[str, str] = {}
        for payload, rid, is_companion in plans:
            action = _check_monotonic_and_idempotency(pg_conn, payload, rid)
            if action == "already_published":
                already_published[payload.scope] = rid
            else:
                to_stage.append((payload, rid, is_companion))

        for target, active_id in already_published.items():
            _verify_recovered_gaps(pg_conn, target, active_id, state_prefix)

        if not to_stage:
            if "hourly" in target_scopes:
                _observe_btc(pg_conn)
            return {
                "status": "already_published",
                "scope": scope,
                "releases": already_published,
                "ops_note": skipped_ops_reason,
            }

        # Determine source_hourly_release_id for daily lineage tracking.
        hourly_in_batch = next((rid for p, rid, _ in plans if p.scope == "hourly"), None)
        if hourly_in_batch is None:
            current_hourly = _get_current_release(pg_conn, "hourly")
            hourly_in_batch = current_hourly["release_id"] if current_hourly else None

        staged_rids: list[str] = []
        audit_reports: dict[str, dict[str, Any]] = {}
        try:
            # WRITE + AUDIT phases (zero impact on serving_active_release)
            for payload, rid, _ in to_stage:
                staged_rids.append(rid)
                _stage_payload(
                    pg_conn,
                    payload,
                    rid,
                    duckdb_path=str(Path(duckdb_path).name),
                    source_hourly_release_id=hourly_in_batch if payload.scope == "daily" else None,
                    fail_after_table=fail_after_table,
                )
                audit_reports[rid] = _audit_staged_payload(
                    pg_conn, payload, rid, state_prefix=state_prefix
                )
        except Exception as exc:
            for rid in staged_rids:
                _mark_failed(pg_conn, rid, exc)
            raise

        # Materialize immutable Claim-Check Parquet bundles before final 1-TX pointer swap if configured.
        claim_checks: dict[str, dict[str, Any]] = {}
        written_bundle_dirs: list[Path] = []
        if effective_claim_dir is not None:
            for payload, rid, _ in to_stage:
                if not needs_bundle(payload.scope):
                    continue
                bundle_dir = effective_claim_dir.resolve() / "releases" / payload.scope / rid
                existed_before = bundle_dir.exists()
                claim_checks[rid] = write_claim_check_bundle(
                    effective_claim_dir,
                    payload,
                    rid,
                    ttl_hours=claim_ttl_hours,
                )
                if not existed_before:
                    written_bundle_dirs.append(bundle_dir)

        # PUBLISH phase: single atomic transaction flipping pointers + committing outbox for all staged scopes!
        published_info: dict[str, dict[str, Any]] = {}
        tx_id = f"tx-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:12]}"
        batch_scopes = sorted(payload.scope for payload, _, _ in to_stage)
        try:
            with pg_conn.transaction():
                for payload, rid, _ in to_stage:
                    # Re-verify current pointer under row lock inside final transaction.
                    cur_row = pg_conn.execute(
                        """
                        SELECT a.release_id, r.as_of_utc
                        FROM state.serving_active_release a
                        JOIN state.serving_releases r ON r.release_id = a.release_id
                        WHERE a.scope = %s
                        FOR UPDATE OF a
                        """,
                        (payload.scope,),
                    ).fetchone()
                    prev_rid = cur_row[0] if cur_row else None
                    if cur_row and payload.as_of_utc < cur_row[1].astimezone(UTC):
                        raise StaleReleaseError(
                            f"Concurrent newer release detected for {payload.scope}"
                        )

                    seq = pg_conn.execute("SELECT nextval('state.serving_publish_seq')").fetchone()[0]
                    row_counts = {
                        name: et.row_count for name, et in payload.tables.items()
                    }
                    has_health_cols = bool(
                        pg_conn.execute(
                            "SELECT 1 FROM information_schema.columns "
                            "WHERE table_schema='state' AND table_name='serving_releases' "
                            "AND column_name='publish_health'"
                        ).fetchone()
                    )
                    pub_health = audit_reports[rid].get("publish_health", "HEALTHY")
                    cov_summary = audit_reports[rid].get("coverage_summary", {})
                    if has_health_cols:
                        pub_ts = pg_conn.execute(
                            """
                            UPDATE state.serving_releases
                            SET status = 'PUBLISHED',
                                published_at = now(),
                                published_seq = %s,
                                row_counts = %s::jsonb,
                                audit_report = %s::jsonb,
                                publish_health = %s,
                                coverage_summary = %s::jsonb,
                                error_message = NULL
                            WHERE release_id = %s
                            RETURNING published_at
                            """,
                            (
                                seq,
                                json.dumps(row_counts),
                                json.dumps(audit_reports[rid]),
                                pub_health,
                                json.dumps(cov_summary),
                                rid,
                            ),
                        ).fetchone()[0]
                    else:
                        pub_ts = pg_conn.execute(
                            """
                            UPDATE state.serving_releases
                            SET status = 'PUBLISHED',
                                published_at = now(),
                                published_seq = %s,
                                row_counts = %s::jsonb,
                                audit_report = %s::jsonb,
                                error_message = NULL
                            WHERE release_id = %s
                            RETURNING published_at
                            """,
                            (seq, json.dumps(row_counts), json.dumps(audit_reports[rid]), rid),
                        ).fetchone()[0]

                    pg_conn.execute(
                        """
                        INSERT INTO state.serving_active_release (scope, release_id, updated_at)
                        VALUES (%s, %s, now())
                        ON CONFLICT (scope) DO UPDATE SET
                            release_id = EXCLUDED.release_id,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (payload.scope, rid),
                    )
                    _verify_recovered_gaps(pg_conn, payload.scope, rid, state_prefix)
                    reason_text = f"WAP publish ({scope})"
                    pg_conn.execute(
                        """
                        INSERT INTO state.serving_release_events (scope, action, from_release_id, to_release_id, reason)
                        VALUES (%s, 'PUBLISH', %s, %s, %s)
                        """,
                        (payload.scope, prev_rid, rid, reason_text),
                    )
                    outbox_ev = enqueue_outbox_event(
                        pg_conn,
                        tx_id=tx_id,
                        batch_scopes=batch_scopes,
                        scope=payload.scope,
                        action="PUBLISH",
                        from_release_id=prev_rid,
                        to_release_id=rid,
                        as_of_utc=payload.as_of_utc,
                        published_at_utc=pub_ts.astimezone(UTC),
                        source_hourly_release_id=hourly_in_batch if payload.scope == "daily" else None,
                        checksum_sha256=payload.checksum_sha256,
                        row_counts=row_counts,
                        reason=reason_text,
                        claim_check=claim_checks.get(rid),
                    ) if effective_claim_dir or os.getenv("SERVING_OUTBOX_ENABLED") == "1" else {}
                    published_info[payload.scope] = {
                        "release_id": rid,
                        "previous_release_id": prev_rid,
                        "as_of_utc": payload.as_of_utc.isoformat(),
                        "published_at": pub_ts.astimezone(UTC).isoformat(),
                        "published_seq": int(seq),
                        "checksum_sha256": payload.checksum_sha256,
                        "row_counts": row_counts,
                        "outbox_event_id": outbox_ev.get("event_id"),
                        "scope_seq": outbox_ev.get("scope_seq"),
                        "tx_id": tx_id,
                        "claim_check": claim_checks.get(rid),
                    }
        except Exception:
            for bundle_dir in written_bundle_dirs:
                shutil.rmtree(bundle_dir, ignore_errors=True)
            raise

        if "hourly" in target_scopes:
            _observe_btc(pg_conn)
        pruned: dict[str, list[str]] = {}
        for payload, _, _ in to_stage:
            deleted = prune_releases(pg_conn, payload.scope, keep_releases=keep_releases)
            if deleted:
                pruned[payload.scope] = deleted

        return {
            "status": "published",
            "scope": scope,
            "published": published_info,
            "already_published": already_published,
            "pruned": pruned,
            "ops_note": skipped_ops_reason,
        }
    finally:
        _release_lock(pg_conn)


def rollback_scope(
    pg_conn,
    scope: str,
    *,
    target_release_id: str | None = None,
    reason: str = "",
    claim_check_dir: str | Path | None = None,
    claim_ttl_hours: int = 168,
) -> dict[str, Any]:
    """Atomically roll back active pointer for a scope without re-ingesting or rebuilding dbt."""
    effective_claim_dir = _claim_directory(claim_check_dir)
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported rollback scope: {scope}")
    if target_release_id is not None:
        _validate_release_id(target_release_id)

    pg_conn.execute("SET TIME ZONE 'UTC'")
    _acquire_lock(pg_conn)
    try:
        ensure_serving_schema(pg_conn)
        with pg_conn.transaction():
            cur = pg_conn.execute(
                """
                SELECT a.release_id, r.published_seq, r.as_of_utc
                FROM state.serving_active_release a
                JOIN state.serving_releases r ON r.release_id = a.release_id
                WHERE a.scope = %s
                FOR UPDATE OF a
                """,
                (scope,),
            ).fetchone()
            if cur is None:
                raise ValueError(f"No active release exists for scope {scope!r}")
            current_rid, current_seq, _ = cur

            if target_release_id is not None:
                if target_release_id == current_rid:
                    raise ValueError(f"Target release {target_release_id!r} is already active")
                target = pg_conn.execute(
                    """
                    SELECT release_id, as_of_utc, status, row_counts, checksum_sha256, source_hourly_release_id
                    FROM state.serving_releases
                    WHERE release_id = %s AND scope = %s
                    """,
                    (target_release_id, scope),
                ).fetchone()
                if target is None:
                    raise ValueError(
                        f"Target release {target_release_id!r} not found for scope {scope!r}"
                    )
                if target[2] != "PUBLISHED":
                    raise ValueError(
                        f"Target release {target_release_id!r} has status {target[2]!r}; "
                        "only PUBLISHED releases can be restored"
                    )
            else:
                target = pg_conn.execute(
                    """
                    SELECT release_id, as_of_utc, status, row_counts, checksum_sha256, source_hourly_release_id
                    FROM state.serving_releases
                    WHERE scope = %s AND status = 'PUBLISHED'
                      AND release_id <> %s
                      AND published_seq < %s
                    ORDER BY published_seq DESC
                    LIMIT 1
                    """,
                    (scope, current_rid, current_seq),
                ).fetchone()
                if target is None:
                    raise ValueError(f"No previous PUBLISHED release available to roll back {scope!r}")

            to_rid, to_as_of, _, expected_counts, to_checksum, to_src_hourly = target

            # Verify backing rows for required tables are still intact before flipping pointer.
            for spec in SPECS_BY_SCOPE[scope]:
                expected = int((expected_counts or {}).get(spec.name, 0))
                actual = pg_conn.execute(
                    f"SELECT count(*) FROM {spec.pg_table} WHERE release_id = %s",
                    (to_rid,),
                ).fetchone()[0]
                if actual != expected:
                    raise AuditFailedError(
                        f"Cannot roll back to {to_rid}: {spec.name} has {actual} rows, expected {expected}"
                    )

            claim_meta = None
            if effective_claim_dir is not None and needs_bundle(scope):
                claim_meta = export_claim_check_from_pg(
                    pg_conn,
                    effective_claim_dir,
                    scope,
                    to_rid,
                    ttl_hours=claim_ttl_hours,
                )

            rb_ts = pg_conn.execute(
                """
                UPDATE state.serving_active_release
                SET release_id = %s, updated_at = now()
                WHERE scope = %s
                RETURNING updated_at
                """,
                (to_rid, scope),
            ).fetchone()[0]
            pg_conn.execute(
                "UPDATE state.serving_releases SET status = 'ROLLED_BACK' WHERE release_id = %s",
                (current_rid,),
            )
            eff_reason = reason or "Manual pointer rollback"
            pg_conn.execute(
                """
                INSERT INTO state.serving_release_events (scope, action, from_release_id, to_release_id, reason)
                VALUES (%s, 'ROLLBACK', %s, %s, %s)
                """,
                (scope, current_rid, to_rid, eff_reason),
            )
            tx_id = f"tx-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:12]}"
            outbox_ev = enqueue_outbox_event(
                pg_conn,
                tx_id=tx_id,
                batch_scopes=[scope],
                scope=scope,
                action="ROLLBACK",
                from_release_id=current_rid,
                to_release_id=to_rid,
                as_of_utc=to_as_of.astimezone(UTC),
                published_at_utc=rb_ts.astimezone(UTC),
                source_hourly_release_id=to_src_hourly if scope == "daily" else None,
                checksum_sha256=to_checksum,
                row_counts={k: int(v) for k, v in (expected_counts or {}).items()},
                reason=eff_reason,
                claim_check=claim_meta,
            ) if effective_claim_dir or os.getenv("SERVING_OUTBOX_ENABLED") == "1" else {}

        if scope == "hourly":
            _observe_btc(pg_conn)
        return {
            "status": "rolled_back",
            "scope": scope,
            "from_release_id": current_rid,
            "to_release_id": to_rid,
            "as_of_utc": to_as_of.astimezone(UTC).isoformat(),
            "reason": eff_reason,
            "outbox_event_id": outbox_ev.get("event_id"),
            "scope_seq": outbox_ev.get("scope_seq"),
            "tx_id": tx_id,
        }
    finally:
        _release_lock(pg_conn)


def list_releases(pg_conn, *, scope: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
    """Read release metadata from public serving.serving_releases (works with reader or owner)."""
    pg_conn.execute("SET TIME ZONE 'UTC'")
    if not _pg_table_exists(pg_conn, "serving.serving_releases"):
        return []
    params: list[Any] = []
    where = ""
    if scope:
        if scope not in VALID_SCOPES:
            raise ValueError(f"Unsupported scope: {scope}")
        where = "WHERE scope = %s"
        params.append(scope)
    params.append(max(1, min(int(limit), 200)))
    rows = pg_conn.execute(
        f"""
        SELECT release_id, scope, as_of_utc, status, is_current,
               published_at, published_seq, checksum_sha256,
               source_hourly_release_id, row_counts, error_message, created_at
        FROM serving.serving_releases
        {where}
        ORDER BY is_current DESC, published_seq DESC NULLS LAST, created_at DESC
        LIMIT %s
        """,
        params,
    ).fetchall()
    return [
        {
            "release_id": r[0],
            "scope": r[1],
            "as_of_utc": r[2].astimezone(UTC).isoformat() if r[2] else None,
            "status": r[3],
            "is_current": bool(r[4]),
            "published_at": r[5].astimezone(UTC).isoformat() if r[5] else None,
            "published_seq": r[6],
            "checksum_sha256": r[7],
            "source_hourly_release_id": r[8],
            "row_counts": r[9],
            "error_message": r[10],
            "created_at": r[11].astimezone(UTC).isoformat() if r[11] else None,
        }
        for r in rows
    ]
