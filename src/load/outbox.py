"""Post-Serving Transactional Outbox, Immutable Claim-Check Bundles, Relay, and Consumer (Option D).

Keeps Kafka/Redpanda strictly off the Batch WAP & Web Dashboard critical path:
- `publish_scope` and `rollback_scope` commit `state.serving_outbox` in the exact same 1-TX as
  `state.serving_active_release` under the WAP advisory lock, with per-scope monotonic `scope_seq`.
- Large analytical snapshots are exported as immutable ZSTD Parquet Claim-Check bundles verified by
  SHA-256 and TTL (`parquet_bundle_v1`), never substituting a newer release when expired or missing.
- `relay_pending_outbox` sends per-scope head-of-line events (`key=scope`) after commit, requiring
  broker delivery ACK before marking `ACKED`, with exponential backoff on broker outages.
- `consume_release_events` enforces idempotent `event_id` deduplication, per-scope causal sequence,
  multi-scope `tx_id`/`batch_scopes` barrier detection, `ROLLBACK` cache invalidation, and DLQ
  head-of-line scope pause with operator `replay`/`skip` recovery.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Context, Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from src.common.lake_writer import json_bytes
from src.load.tables import SPECS_BY_SCOPE, ServingTableSpec

if TYPE_CHECKING:
    from src.load.wap import ExtractedTable, ScopePayload

RELEASE_TOPIC = "serving.release.v1"
DLQ_TOPIC = "serving.dlq.v1"
CLAIM_FORMAT = "parquet_bundle_v1"
SCHEMA_VERSION = 1
RELAY_LOCK_KEY = "crypto_quant:serving_outbox_relay"


VALID_SCOPES = ("hourly", "daily", "history", "ops")
SCOPE_PARTITIONS: dict[str, int] = {
    "hourly": 0,
    "daily": 1,
    "history": 2,
    "ops": 3,
}

_QUANT_18 = Decimal("0.000000000000000001")
_DEC_CTX_38 = Context(prec=38)

# Exact column-type registry matching sql/serving/001_serving_wap.sql so Parquet Claim-Check
# bundles preserve DECIMAL(38,18), UTC timestamps, dates, booleans, and 24-slot float64 arrays.
_DECIMAL_COLS = frozenset({
    "open", "high", "low", "close", "volume", "quote_asset_volume", "prev_close_1h",
    "taker_sell_quote_vol", "net_taker_flow_usd", "okx_close", "tvl_usd",
    "fees_24h_usd", "fees_7d_usd", "fees_30d_usd",
    "revenue_24h_usd", "revenue_7d_usd", "revenue_30d_usd",
    "total_tvl_usd", "total_fees_30d_usd", "total_revenue_30d_usd",
    "net", "fees_usd", "revenue_usd",
})
_BOOL_COLS = frozenset({"is_missing", "has_okx_reconciliation", "is_active", "is_configured"})
_INT_COLS = frozenset({
    "number_of_trades", "bars_available_7d", "bars_history_count", "pair_days_30d",
    "fundamental_age_days", "factors_available", "sector_rank",
    "asset_count", "ranked_count", "partial_count", "not_rankable_count",
    "tvl_reporting_assets", "fees_reporting_assets", "hours", "trades", "lag_hours",
    "total_assets", "ranked_assets", "partial_assets", "stale_fundamental_assets",
    "fresh_series", "warn_series", "stale_series", "not_configured_series", "okx_outliers_total",
})
_DATE_COLS = frozenset({
    "bar_date", "snapshot_dt", "as_of_dt", "fundamental_snapshot_dt", "metric_date",
})
_TS_COLS = frozenset({
    "bar_ts", "close_time", "_ingested_at", "as_of_bar_ts",
    "watermark_utc", "latest_bar_utc", "latest_ingested_at", "evaluated_at_utc",
})
_LIST_FLOAT_COLS = frozenset({"net_by_hour"})
_FLOAT_COLS = frozenset({
    "pct_return_1h", "taker_buy_ratio", "avg_trade_size_usd", "vol_zscore_24h",
    "avg_vol_5m_usd", "std_vol_5m_usd", "avg_taker_buy_7d", "std_taker_buy_7d",
    "hourly_ret_std_7d", "avg_trade_size_7d", "pct_return_1d", "okx_close_diff_pct",
    "ret_1d", "ret_7d", "ret_30d", "ma_7", "ma_30", "dist_from_ma30_pct",
    "vol_30d_ann", "quote_vol_30d_avg", "drawdown_90d",
    "fee_tvl_ann", "rev_tvl_ann", "rev_to_fee_ratio", "ps_fees_ann", "ps_rev_ann",
    "fundamental_coverage_ratio", "corr_vs_btc_30d", "beta_vs_btc_30d", "btc_ret_30d",
    "residual_return_30d", "sector_corr_30d",
    "rank_momentum", "rank_taker_flow", "rank_liquidity", "rank_low_vol",
    "rank_fees", "rank_fee_tvl", "data_completeness", "composite_score_weighted",
    "strict_fundamental_score", "sector_fee_tvl_ann", "avg_ret_7d", "avg_ret_30d",
    "avg_residual_return_30d", "avg_beta_vs_btc_30d",
    "asia_avg_taker_buy_7d", "europe_avg_taker_buy_7d", "us_avg_taker_buy_7d",
    "asia_quote_vol_share_7d", "europe_quote_vol_share_7d", "us_quote_vol_share_7d",
})


class ReleaseSnapshotError(ValueError):
    """Base class for immutable release snapshot access or verification failures."""


class MissingReleaseSnapshotError(ReleaseSnapshotError):
    """Raised when the exact requested release_id snapshot is missing."""


class ExpiredReleaseSnapshotError(ReleaseSnapshotError):
    """Raised when a Claim-Check snapshot is past its expires_at_utc retention window."""


class CorruptReleaseSnapshotError(ReleaseSnapshotError):
    """Raised when a Claim-Check manifest, Parquet file, or event envelope fails SHA-256."""


class ScopeBlockedError(RuntimeError):
    """Raised when a scope has an unresolved DLQ gap or out-of-order sequence jump."""


class InjectedOutboxFault(RuntimeError):
    """Deterministic fault injection exception for relay and consumer recovery drills."""


@dataclass(frozen=True)
class VerifiedReleaseSnapshot:
    scope: str
    release_id: str
    as_of_utc: datetime
    checksum_sha256: str
    tables: dict[str, pa.Table]
    row_counts: dict[str, int]


def needs_bundle(scope: str) -> bool:
    """With a claim store, legacy publishers snapshot every release."""
    return os.getenv("SERVING_SELECTIVE_CLAIMS") != "1" or scope in {"daily", "history"}


def _now_utc(now_utc: datetime | None = None) -> datetime:
    if now_utc is None:
        return datetime.now(UTC)
    if now_utc.tzinfo is None:
        raise ValueError("now_utc must be timezone-aware")
    return now_utc.astimezone(UTC)


def _parse_iso_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Expected UTC timestamp with offset, got {raw!r}")
    return dt.astimezone(UTC)


def _canonical_token(val: Any) -> str:
    if val is None:
        return "\x00"
    if isinstance(val, bool):
        return "T" if val else "F"
    if isinstance(val, Decimal):
        norm = val.normalize(_DEC_CTX_38)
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


def _arrow_type_for_column(col: str) -> pa.DataType:
    if col in _DECIMAL_COLS:
        return pa.decimal128(38, 18)
    if col in _BOOL_COLS:
        return pa.bool_()
    if col in _INT_COLS:
        return pa.int64()
    if col in _DATE_COLS:
        return pa.date32()
    if col in _TS_COLS:
        return pa.timestamp("us", tz="UTC")
    if col in _LIST_FLOAT_COLS:
        return pa.list_(pa.float64())
    if col in _FLOAT_COLS:
        return pa.float64()
    return pa.string()


def _arrow_schema_for_spec(spec: ServingTableSpec) -> pa.Schema:
    return pa.schema([(col, _arrow_type_for_column(col)) for col in spec.columns])


def _coerce_for_arrow(val: Any, col: str) -> Any:
    if val is None:
        return None
    if col in _DECIMAL_COLS:
        dec = val if isinstance(val, Decimal) else Decimal(str(val))
        return dec.quantize(_QUANT_18, context=_DEC_CTX_38)
    if col in _TS_COLS and isinstance(val, datetime):
        return val.astimezone(UTC)
    if col in _LIST_FLOAT_COLS and isinstance(val, list):
        return [None if item is None else float(item) for item in val]
    if col in _FLOAT_COLS:
        return float(val)
    if col in _INT_COLS:
        return int(val)
    if col in _BOOL_COLS:
        return bool(val)
    return val


def _rows_to_arrow_table(spec: ServingTableSpec, rows: list[tuple[Any, ...]]) -> pa.Table:
    schema = _arrow_schema_for_spec(spec)
    arrays: list[pa.Array] = []
    for idx, col in enumerate(spec.columns):
        col_vals = [_coerce_for_arrow(r[idx], col) for r in rows]
        arrays.append(pa.array(col_vals, type=schema.field(idx).type))
    return pa.Table.from_arrays(arrays, schema=schema)


def _compute_arrow_table_digest(spec: ServingTableSpec, table: pa.Table) -> str:
    digest = hashlib.sha256()
    num_rows = table.num_rows
    digest.update(f"{spec.name}:{num_rows}\n".encode())
    if num_rows == 0:
        return digest.hexdigest()
    py_cols = [table.column(col).to_pylist() for col in spec.columns]
    for row_idx in range(num_rows):
        tokens = [_canonical_token(py_cols[col_idx][row_idx]) for col_idx in range(len(spec.columns))]
        digest.update(("|".join(tokens) + "\n").encode())
    return digest.hexdigest()


def _resolve_safe_subpath(root: Path, relative_key: str) -> Path:
    base = root.resolve()
    rel = Path(relative_key)
    if rel.is_absolute() or ".." in rel.parts:
        raise CorruptReleaseSnapshotError(f"Unsafe Claim-Check path outside root: {relative_key!r}")
    candidate = base / rel
    # Check every existing segment for symlinks before resolving.
    cur = base
    for part in rel.parts:
        cur = cur / part
        if cur.exists() and cur.is_symlink():
            raise CorruptReleaseSnapshotError(f"Symlink forbidden in Claim-Check path: {relative_key!r}")
    resolved = candidate.resolve()
    if base not in resolved.parents and resolved != base:
        raise CorruptReleaseSnapshotError(f"Claim-Check path escapes root: {relative_key!r}")
    return candidate


# =============================================================================
# 1. Immutable Claim-Check Bundle (parquet_bundle_v1)
# =============================================================================


def _write_bundle_tables(
    claim_root: Path,
    *,
    scope: str,
    release_id: str,
    as_of_utc: datetime,
    checksum_sha256: str,
    extracted_tables: dict[str, ExtractedTable],
    ttl_hours: int = 168,
    now_utc: datetime | None = None,
    fresh: bool = False,
) -> dict[str, Any]:
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope: {scope}")
    if ttl_hours <= 0:
        raise ValueError("ttl_hours must be positive")

    root = Path(claim_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    tmp_parent = root / ".tmp"
    tmp_parent.mkdir(parents=True, exist_ok=True)
    work_dir = tmp_parent / f"{release_id}-{uuid4().hex[:10]}"
    work_dir.mkdir(parents=True, exist_ok=False)

    now = _now_utc(now_utc)
    expires = now + timedelta(hours=int(ttl_hours))
    bundle_rel_dir = f"releases/{scope}/{release_id}"
    if fresh:
        # A rollback is a new delivery. Keep the previous event's immutable files intact.
        bundle_rel_dir += f"~{uuid4().hex}"
    bundle_key = f"{bundle_rel_dir}/manifest.json"
    dest_dir = _resolve_safe_subpath(root, bundle_rel_dir)

    try:
        manifest_tables: dict[str, dict[str, Any]] = {}
        for spec in SPECS_BY_SCOPE[scope]:
            et = extracted_tables[spec.name]
            file_name = f"{spec.name}.parquet"
            out_file = work_dir / file_name
            arrow_tbl = _rows_to_arrow_table(spec, et.rows)
            pq.write_table(arrow_tbl, out_file, compression="zstd")
            file_bytes = out_file.read_bytes()
            manifest_tables[spec.name] = {
                "file": file_name,
                "rows": et.row_count,
                "table_digest": et.table_digest,
                "file_sha256": hashlib.sha256(file_bytes).hexdigest(),
            }

        # If an identical immutable bundle already exists (e.g. retry), reuse its manifest timestamp
        # so manifest_sha256 remains deterministic across idempotent retries.
        existing_manifest = dest_dir / "manifest.json"
        if existing_manifest.is_file() and not existing_manifest.is_symlink():
            old_raw = existing_manifest.read_bytes()
            old_doc = json.loads(old_raw)
            if (
                old_doc.get("release_id") == release_id
                and old_doc.get("scope") == scope
                and old_doc.get("checksum_sha256") == checksum_sha256
                and old_doc.get("tables") == manifest_tables
            ):
                shutil.rmtree(work_dir, ignore_errors=True)
                return {
                    "format": CLAIM_FORMAT,
                    "bundle_key": bundle_key,
                    "manifest_sha256": hashlib.sha256(old_raw).hexdigest(),
                    "checksum_sha256": checksum_sha256,
                    "expires_at_utc": old_doc["expires_at_utc"],
                }

        manifest = {
            "format": CLAIM_FORMAT,
            "schema_version": SCHEMA_VERSION,
            "scope": scope,
            "release_id": release_id,
            "as_of_utc": as_of_utc.astimezone(UTC).isoformat(),
            "created_at_utc": now.isoformat(),
            "expires_at_utc": expires.isoformat(),
            "checksum_sha256": checksum_sha256,
            "tables": manifest_tables,
        }
        manifest_bytes = json_bytes(manifest)
        manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
        (work_dir / "manifest.json").write_bytes(manifest_bytes)

        dest_dir.parent.mkdir(parents=True, exist_ok=True)
        if dest_dir.exists():
            shutil.rmtree(dest_dir)
        work_dir.rename(dest_dir)
        return {
            "format": CLAIM_FORMAT,
            "bundle_key": bundle_key,
            "manifest_sha256": manifest_sha,
            "checksum_sha256": checksum_sha256,
            "expires_at_utc": expires.isoformat(),
        }
    except Exception:
        shutil.rmtree(work_dir, ignore_errors=True)
        raise


def write_claim_check_bundle(
    claim_root: str | Path,
    payload: ScopePayload,
    release_id: str,
    *,
    ttl_hours: int = 168,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Materialize an immutable ZSTD Parquet Claim-Check bundle for a staged ScopePayload."""
    return _write_bundle_tables(
        Path(claim_root),
        scope=payload.scope,
        release_id=release_id,
        as_of_utc=payload.as_of_utc,
        checksum_sha256=payload.checksum_sha256,
        extracted_tables=payload.tables,
        ttl_hours=ttl_hours,
        now_utc=now_utc,
    )


def export_claim_check_from_pg(
    pg_conn,
    claim_root: str | Path,
    scope: str,
    release_id: str,
    *,
    ttl_hours: int = 168,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Export an immutable Claim-Check bundle directly from versioned `state.serving_*` rows."""
    from src.load.wap import ExtractedTable

    meta = pg_conn.execute(
        """
        SELECT scope, as_of_utc, checksum_sha256, status
        FROM state.serving_releases
        WHERE release_id = %s
        """,
        (release_id,),
    ).fetchone()
    if meta is None:
        raise MissingReleaseSnapshotError(f"Release {release_id!r} not found in state.serving_releases")
    rel_scope, as_of_utc, expected_checksum, status = meta
    if rel_scope != scope:
        raise ReleaseSnapshotError(f"Release {release_id!r} belongs to {rel_scope!r}, not {scope!r}")
    if status not in {"PUBLISHED", "ROLLED_BACK"}:
        raise ReleaseSnapshotError(f"Release {release_id!r} has non-exportable status {status!r}")

    extracted: dict[str, ExtractedTable] = {}
    scope_hasher = hashlib.sha256()
    scope_hasher.update(f"scope={scope}\n".encode())

    for spec in SPECS_BY_SCOPE[scope]:
        col_sql = ", ".join(spec.columns)
        order_sql = f" ORDER BY {', '.join(spec.pk)}" if spec.pk else ""
        raw_rows = pg_conn.execute(
            f"SELECT {col_sql} FROM {spec.pg_table} WHERE release_id = %s{order_sql}",
            (release_id,),
        ).fetchall()
        h = hashlib.sha256()
        h.update(f"{spec.name}:{len(raw_rows)}\n".encode())
        norm_rows: list[tuple[Any, ...]] = []
        for row in raw_rows:
            norm = tuple(
                v.astimezone(UTC) if isinstance(v, datetime) else v for v in row
            )
            h.update(("|".join(_canonical_token(v) for v in norm) + "\n").encode())
            norm_rows.append(norm)
        t_digest = h.hexdigest()

        et = ExtractedTable(
            spec=spec,
            rows=norm_rows,
            row_count=len(norm_rows),
            control_sums={},
            min_time=None,
            max_time=None,
            max_close_time=None,
            table_digest=t_digest,
        )
        extracted[spec.name] = et
        scope_hasher.update(f"{spec.name}:{et.row_count}:{et.table_digest}\n".encode())

    actual_checksum = scope_hasher.hexdigest()
    if actual_checksum != expected_checksum:
        raise MissingReleaseSnapshotError(
            f"Backing rows for {release_id!r} no longer match release checksum "
            f"(expected {expected_checksum}, got {actual_checksum})"
        )

    return _write_bundle_tables(
        Path(claim_root),
        scope=scope,
        release_id=release_id,
        as_of_utc=as_of_utc.astimezone(UTC),
        checksum_sha256=expected_checksum,
        extracted_tables=extracted,
        ttl_hours=ttl_hours,
        now_utc=now_utc,
        fresh=True,
    )


def load_claim_check_bundle(
    claim_root: str | Path,
    event: dict[str, Any],
    *,
    now_utc: datetime | None = None,
) -> VerifiedReleaseSnapshot:
    """Load and cryptographically verify an immutable Claim-Check Parquet bundle for exact `to_release_id`."""
    verify_event_envelope(event)
    claim = event.get("claim_check")
    if not isinstance(claim, dict):
        raise MissingReleaseSnapshotError(
            f"Event {event.get('event_id')!r} carries no claim_check reference"
        )
    if claim.get("format") != CLAIM_FORMAT:
        raise CorruptReleaseSnapshotError(f"Unsupported Claim-Check format: {claim.get('format')!r}")

    root = Path(claim_root).resolve()
    manifest_path = _resolve_safe_subpath(root, str(claim.get("bundle_key", "")))
    if not manifest_path.is_file():
        raise MissingReleaseSnapshotError(
            f"Claim-Check snapshot missing for release {event['to_release_id']!r}: {claim.get('bundle_key')!r}"
        )

    manifest_bytes = manifest_path.read_bytes()
    actual_manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    if actual_manifest_sha != claim.get("manifest_sha256"):
        raise CorruptReleaseSnapshotError(
            f"Claim-Check manifest SHA-256 mismatch for {event['to_release_id']!r}"
        )

    manifest = json.loads(manifest_bytes)
    scope = event["scope"]
    release_id = event["to_release_id"]
    if (
        manifest.get("format") != CLAIM_FORMAT
        or manifest.get("schema_version") != SCHEMA_VERSION
        or manifest.get("scope") != scope
        or manifest.get("release_id") != release_id
        or manifest.get("checksum_sha256") != event["checksum_sha256"]
        or claim.get("checksum_sha256") != event["checksum_sha256"]
    ):
        raise CorruptReleaseSnapshotError(
            f"Claim-Check metadata mismatch against event envelope for {release_id!r}"
        )

    now = _now_utc(now_utc)
    expires_at = _parse_iso_utc(manifest["expires_at_utc"])
    if now > expires_at:
        raise ExpiredReleaseSnapshotError(
            f"Claim-Check snapshot {release_id!r} expired at {expires_at.isoformat()} "
            f"(now={now.isoformat()}); refusing to substitute current Serving release"
        )

    bundle_dir_rel = str(Path(claim["bundle_key"]).parent.as_posix())
    tables_meta = manifest.get("tables") or {}
    loaded_tables: dict[str, pa.Table] = {}
    row_counts: dict[str, int] = {}
    scope_hasher = hashlib.sha256()
    scope_hasher.update(f"scope={scope}\n".encode())

    for spec in SPECS_BY_SCOPE[scope]:
        tmeta = tables_meta.get(spec.name)
        if not isinstance(tmeta, dict):
            raise CorruptReleaseSnapshotError(f"Missing table {spec.name!r} in Claim-Check manifest")
        file_rel = f"{bundle_dir_rel}/{tmeta['file']}"
        parquet_path = _resolve_safe_subpath(root, file_rel)
        if not parquet_path.is_file():
            raise MissingReleaseSnapshotError(f"Missing Parquet file {file_rel!r} for {release_id!r}")
        raw_parquet = parquet_path.read_bytes()
        if hashlib.sha256(raw_parquet).hexdigest() != tmeta.get("file_sha256"):
            raise CorruptReleaseSnapshotError(f"Parquet SHA-256 mismatch in {file_rel!r}")

        tbl = pq.read_table(parquet_path)
        expected_rows = int(tmeta["rows"])
        if tbl.num_rows != expected_rows:
            raise CorruptReleaseSnapshotError(
                f"Row count mismatch in {file_rel!r}: {tbl.num_rows} != {expected_rows}"
            )
        expected_event_rows = event.get("row_counts", {}).get(spec.name)
        if expected_event_rows is not None and tbl.num_rows != int(expected_event_rows):
            raise CorruptReleaseSnapshotError(
                f"Event row_counts mismatch for {spec.name}: {tbl.num_rows} != {expected_event_rows}"
            )

        recomputed_digest = _compute_arrow_table_digest(spec, tbl)
        if recomputed_digest != tmeta.get("table_digest"):
            raise CorruptReleaseSnapshotError(
                f"Canonical data digest mismatch in {file_rel!r}"
            )
        loaded_tables[spec.name] = tbl
        row_counts[spec.name] = tbl.num_rows
        scope_hasher.update(f"{spec.name}:{tbl.num_rows}:{recomputed_digest}\n".encode())

    if scope_hasher.hexdigest() != event["checksum_sha256"]:
        raise CorruptReleaseSnapshotError(
            f"Recomputed scope checksum mismatch for {release_id!r}"
        )

    return VerifiedReleaseSnapshot(
        scope=scope,
        release_id=release_id,
        as_of_utc=_parse_iso_utc(manifest["as_of_utc"]),
        checksum_sha256=event["checksum_sha256"],
        tables=loaded_tables,
        row_counts=row_counts,
    )


def prune_claim_check_bundles(
    claim_root: str | Path,
    *,
    protected_release_ids: set[str] | frozenset[str] = frozenset(),
    now_utc: datetime | None = None,
) -> list[str]:
    """Remove expired Claim-Check Parquet bundles that are not pinned by active releases or leases."""
    root = Path(claim_root).resolve()
    releases_dir = root / "releases"
    if not releases_dir.is_dir():
        return []
    now = _now_utc(now_utc)
    removed: list[str] = []
    for scope_dir in sorted(releases_dir.iterdir()):
        if not scope_dir.is_dir() or scope_dir.is_symlink():
            continue
        for bundle_dir in sorted(scope_dir.iterdir()):
            if not bundle_dir.is_dir() or bundle_dir.is_symlink():
                continue
            rid = bundle_dir.name.split("~", 1)[0]
            if rid in protected_release_ids:
                continue
            manifest_path = bundle_dir / "manifest.json"
            if not manifest_path.is_file():
                continue
            try:
                doc = json.loads(manifest_path.read_bytes())
                expires_at = _parse_iso_utc(doc["expires_at_utc"])
            except Exception:
                continue
            if now > expires_at:
                shutil.rmtree(bundle_dir)
                removed.append(rid)
    return removed


# =============================================================================
# 2. Transactional Outbox Envelope & PG State Integration
# =============================================================================


def build_release_event(
    *,
    tx_id: str,
    batch_scopes: list[str] | tuple[str, ...],
    scope: str,
    scope_seq: int,
    action: str,
    from_release_id: str | None,
    to_release_id: str,
    as_of_utc: datetime,
    published_at_utc: datetime,
    source_hourly_release_id: str | None,
    checksum_sha256: str,
    row_counts: dict[str, int],
    reason: str,
    claim_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope: {scope}")
    if action not in {"PUBLISH", "ROLLBACK"}:
        raise ValueError(f"Unsupported outbox action: {action}")
    if int(scope_seq) <= 0:
        raise ValueError("scope_seq must be > 0")
    canonical_scopes = sorted({str(s) for s in batch_scopes})
    if scope not in canonical_scopes:
        raise ValueError(f"scope {scope!r} missing from batch_scopes {canonical_scopes!r}")

    envelope: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "topic": RELEASE_TOPIC,
        "tx_id": tx_id,
        "batch_scopes": canonical_scopes,
        "scope": scope,
        "scope_seq": int(scope_seq),
        "action": action,
        "from_release_id": from_release_id,
        "to_release_id": to_release_id,
        "as_of_utc": as_of_utc.astimezone(UTC).isoformat(),
        "published_at_utc": published_at_utc.astimezone(UTC).isoformat(),
        "source_hourly_release_id": source_hourly_release_id,
        "checksum_sha256": checksum_sha256,
        "row_counts": {str(k): int(v) for k, v in sorted(row_counts.items())},
        "reason": reason,
        "claim_check": claim_check,
    }
    envelope["event_id"] = hashlib.sha256(json_bytes(envelope)).hexdigest()
    return envelope


def verify_event_envelope(event: dict[str, Any]) -> None:
    """Validate schema_version, forbidden fields, and content-addressed event_id SHA-256."""
    if not isinstance(event, dict):
        raise CorruptReleaseSnapshotError("Event payload must be a JSON object")
    if event.get("schema_version") != SCHEMA_VERSION:
        raise CorruptReleaseSnapshotError(
            f"Unsupported schema_version: {event.get('schema_version')!r}"
        )
    if event.get("scope") not in VALID_SCOPES:
        raise CorruptReleaseSnapshotError(f"Invalid scope in event: {event.get('scope')!r}")
    if event.get("action") not in {"PUBLISH", "ROLLBACK"}:
        raise CorruptReleaseSnapshotError(f"Invalid action in event: {event.get('action')!r}")
    if type(event.get("scope_seq")) is not int or not 0 < event["scope_seq"] < 2**63:
        raise CorruptReleaseSnapshotError(f"Invalid scope_seq in event: {event.get('scope_seq')!r}")
    batch_scopes = event.get("batch_scopes")
    if not isinstance(batch_scopes, list) or event["scope"] not in batch_scopes:
        raise CorruptReleaseSnapshotError("Invalid batch_scopes in event")

    event_id = event.get("event_id")
    if not isinstance(event_id, str) or len(event_id) != 64:
        raise CorruptReleaseSnapshotError("Missing or invalid 64-char SHA-256 event_id")

    unsigned = {k: v for k, v in event.items() if k != "event_id"}
    expected_id = hashlib.sha256(json_bytes(unsigned)).hexdigest()
    if expected_id != event_id:
        raise CorruptReleaseSnapshotError(
            f"Event SHA-256 mismatch: expected {expected_id}, got {event_id}"
        )


def enqueue_outbox_event(
    pg_conn,
    *,
    tx_id: str,
    batch_scopes: list[str] | tuple[str, ...],
    scope: str,
    action: str,
    from_release_id: str | None,
    to_release_id: str,
    as_of_utc: datetime,
    published_at_utc: datetime,
    source_hourly_release_id: str | None,
    checksum_sha256: str,
    row_counts: dict[str, int],
    reason: str,
    claim_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Allocate gap-free per-scope sequence and insert outbox row inside caller's active 1-TX."""
    scope_seq = pg_conn.execute(
        """
        INSERT INTO state.serving_scope_seq (scope, last_seq, updated_at)
        VALUES (%s, 1, now())
        ON CONFLICT (scope) DO UPDATE SET
            last_seq = state.serving_scope_seq.last_seq + 1,
            updated_at = now()
        RETURNING last_seq
        """,
        (scope,),
    ).fetchone()[0]

    event = build_release_event(
        tx_id=tx_id,
        batch_scopes=batch_scopes,
        scope=scope,
        scope_seq=int(scope_seq),
        action=action,
        from_release_id=from_release_id,
        to_release_id=to_release_id,
        as_of_utc=as_of_utc,
        published_at_utc=published_at_utc,
        source_hourly_release_id=source_hourly_release_id,
        checksum_sha256=checksum_sha256,
        row_counts=row_counts,
        reason=reason,
        claim_check=claim_check,
    )
    pg_conn.execute(
        """
        INSERT INTO state.serving_outbox (
            event_id, tx_id, batch_scopes, scope, scope_seq, action,
            from_release_id, to_release_id, as_of_utc, source_hourly_release_id,
            checksum_sha256, row_counts, claim_check, payload
        ) VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s::jsonb, %s::jsonb, %s::jsonb
        )
        """,
        (
            event["event_id"],
            tx_id,
            event["batch_scopes"],
            scope,
            event["scope_seq"],
            action,
            from_release_id,
            to_release_id,
            as_of_utc.astimezone(UTC),
            source_hourly_release_id,
            checksum_sha256,
            json.dumps(event["row_counts"]),
            json.dumps(claim_check) if claim_check is not None else None,
            json.dumps(event),
        ),
    )
    return event


def find_release_claim_check(pg_conn, scope: str, release_id: str) -> dict[str, Any] | None:
    """Return the latest Claim-Check metadata previously recorded for `(scope, release_id)`."""
    row = pg_conn.execute(
        """
        SELECT claim_check
        FROM state.serving_outbox
        WHERE scope = %s AND to_release_id = %s AND claim_check IS NOT NULL
        ORDER BY scope_seq DESC
        LIMIT 1
        """,
        (scope, release_id),
    ).fetchone()
    return row[0] if row and row[0] is not None else None


def acquire_release_lease(
    pg_conn,
    consumer_group: str,
    scope: str,
    release_id: str,
    *,
    ttl_seconds: int = 3600,
) -> None:
    """Pin `release_id` against `prune_releases` while a consumer inspects backing tables."""
    if scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope: {scope}")
    if ttl_seconds <= 0:
        raise ValueError("ttl_seconds must be positive")
    with pg_conn.transaction():
        pg_conn.execute(
            """
            INSERT INTO state.serving_release_leases (
                consumer_group, release_id, scope, leased_at, expires_at
            ) VALUES (%s, %s, %s, now(), now() + (%s * interval '1 second'))
            ON CONFLICT (consumer_group, release_id) DO UPDATE SET
                leased_at = now(),
                expires_at = EXCLUDED.expires_at
            """,
            (consumer_group, release_id, scope, int(ttl_seconds)),
        )


def release_lease(pg_conn, consumer_group: str, release_id: str) -> None:
    with pg_conn.transaction():
        pg_conn.execute(
            "DELETE FROM state.serving_release_leases WHERE consumer_group = %s AND release_id = %s",
            (consumer_group, release_id),
        )


def protected_outbox_releases(pg_conn, scope: str) -> set[str]:
    """Return release_ids in `scope` pinned by PENDING outbox rows or unexpired consumer leases."""
    pinned: set[str] = set()
    rows = pg_conn.execute(
        """
        SELECT to_release_id FROM state.serving_outbox
        WHERE scope = %s AND status = 'PENDING'
        UNION
        SELECT release_id FROM state.serving_release_leases
        WHERE scope = %s AND expires_at > now()
        """,
        (scope, scope),
    ).fetchall()
    for (rid,) in rows:
        if rid:
            pinned.add(rid)
    return pinned


# =============================================================================
# 3. Broker Producer Helper & Post-Commit Outbox Relay
# =============================================================================


def send_kafka_event(
    producer: Any,
    topic: str,
    *,
    key: str,
    event: dict[str, Any],
    partition: int | None = None,
    timeout_sec: float = 10.0,
) -> tuple[int, int]:
    """Send one JSON event and require a valid broker delivery ACK `(partition, offset)`."""
    delivered: list[tuple[Any, Any]] = []
    kwargs: dict[str, Any] = {
        "key": key.encode("utf-8"),
        "value": json_bytes(event),
        "on_delivery": lambda err, msg: delivered.append((err, msg)),
    }
    if partition is not None:
        kwargs["partition"] = int(partition)
    producer.produce(topic, **kwargs)
    remaining = producer.flush(timeout_sec)
    if remaining or not delivered or delivered[0][0] is not None:
        detail = delivered[0][0] if delivered else "flush_timeout"
        raise RuntimeError(f"No delivery ACK for {topic}: {detail}")
    msg = delivered[0][1]
    ack_partition = msg.partition() if hasattr(msg, "partition") else (partition or 0)
    ack_offset = msg.offset()
    if ack_partition is None or ack_partition < 0 or ack_offset is None or ack_offset < 0:
        raise RuntimeError(
            f"Invalid ACK metadata for {topic}: partition={ack_partition}, offset={ack_offset}"
        )
    return int(ack_partition), int(ack_offset)


def build_kafka_producer(bootstrap_servers: str | None = None) -> Any:
    from confluent_kafka import Producer

    servers = bootstrap_servers or os.environ["KAFKA_BOOTSTRAP"]
    return Producer({
        "bootstrap.servers": servers,
        "allow.auto.create.topics": False,
        "enable.idempotence": True,
        "acks": "all",
        "max.in.flight.requests.per.connection": 1,
        "message.timeout.ms": 10000,
    })


def relay_pending_outbox(
    pg_conn,
    producer: Any | None = None,
    *,
    bootstrap_servers: str | None = None,
    topic: str = RELEASE_TOPIC,
    use_scope_partitions: bool = True,
    max_events: int = 50,
    backoff_base_seconds: float = 2.0,
    max_backoff_seconds: float = 300.0,
    fault: str | None = None,
) -> dict[str, Any]:
    """Poll committed PENDING outbox rows in per-scope head-of-line order and ACK after Kafka flush."""
    pg_conn.execute("SET TIME ZONE 'UTC'")
    locked = pg_conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (RELAY_LOCK_KEY,)
    ).fetchone()[0]
    if not locked:
        return {"status": "busy", "acked": 0, "failed": 0, "events": []}

    own_producer = producer is None
    acked_events: list[dict[str, Any]] = []
    failed_events: list[dict[str, Any]] = []
    try:
        for _ in range(max(1, int(max_events))):
            # Strictly fetch ONLY the lowest un-ACKed scope_seq per scope whose backoff timer elapsed.
            heads = pg_conn.execute(
                """
                WITH head_per_scope AS (
                    SELECT DISTINCT ON (scope)
                        event_id, scope, scope_seq, payload, attempts, next_attempt_at, created_at
                    FROM state.serving_outbox
                    WHERE status = 'PENDING'
                    ORDER BY scope, scope_seq ASC
                )
                SELECT event_id, scope, scope_seq, payload, attempts
                FROM head_per_scope
                WHERE next_attempt_at <= now()
                ORDER BY created_at ASC, scope ASC
                """
            ).fetchall()
            if not heads:
                break

            progressed_in_round = False
            for event_id, scope, scope_seq, payload, attempts in heads:
                if len(acked_events) + len(failed_events) >= max_events:
                    break
                try:
                    if producer is None:
                        producer = build_kafka_producer(bootstrap_servers)
                    part = SCOPE_PARTITIONS[scope] if use_scope_partitions else 0
                    ack_part, ack_offset = send_kafka_event(
                        producer,
                        topic,
                        key=scope,
                        event=payload,
                        partition=part,
                    )
                    if fault == "after_ack_before_db":
                        raise InjectedOutboxFault("after_ack_before_db")
                    with pg_conn.transaction():
                        pg_conn.execute(
                            """
                            UPDATE state.serving_outbox
                            SET status = 'ACKED',
                                attempts = attempts + 1,
                                acked_at = now(),
                                kafka_topic = %s,
                                kafka_partition = %s,
                                kafka_offset = %s,
                                last_error = NULL
                            WHERE event_id = %s
                            """,
                            (topic, ack_part, ack_offset, event_id),
                        )
                    acked_events.append({
                        "event_id": event_id,
                        "scope": scope,
                        "scope_seq": int(scope_seq),
                        "partition": ack_part,
                        "offset": ack_offset,
                    })
                    progressed_in_round = True
                except InjectedOutboxFault:
                    raise
                except Exception as exc:
                    next_attempt = int(attempts) + 1
                    delay = min(
                        float(max_backoff_seconds),
                        float(backoff_base_seconds) * (2 ** min(next_attempt - 1, 10)),
                    )
                    err_text = f"{type(exc).__name__}: {str(exc)[:300]}"
                    with pg_conn.transaction():
                        pg_conn.execute(
                            """
                            UPDATE state.serving_outbox
                            SET attempts = %s,
                                next_attempt_at = now() + (%s * interval '1 second'),
                                last_error = %s
                            WHERE event_id = %s
                            """,
                            (next_attempt, delay, err_text, event_id),
                        )
                    failed_events.append({
                        "event_id": event_id,
                        "scope": scope,
                        "scope_seq": int(scope_seq),
                        "attempts": next_attempt,
                        "retry_in_seconds": delay,
                        "error": err_text,
                    })
            if not progressed_in_round:
                break

        return {
            "status": "ok" if not failed_events else "degraded",
            "acked": len(acked_events),
            "failed": len(failed_events),
            "events": acked_events,
            "errors": failed_events,
        }
    finally:
        if own_producer and producer is not None and hasattr(producer, "flush"):
            try:
                producer.flush(2.0)
            except Exception:
                pass
        pg_conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 0))", (RELAY_LOCK_KEY,))


# =============================================================================
# 4. Idempotent Ordered Consumer, Multi-Scope Barrier, Rollback & DLQ Gate
# =============================================================================


def _verify_pinned_pg_release(pg_conn, event: dict[str, Any]) -> dict[str, int]:
    """Verify exact `to_release_id` still exists intact in `state.serving_*` (never substitutes current)."""
    release_id = event["to_release_id"]
    scope = event["scope"]
    row = pg_conn.execute(
        """
        SELECT scope, status, checksum_sha256, row_counts
        FROM state.serving_releases
        WHERE release_id = %s
        """,
        (release_id,),
    ).fetchone()
    if row is None:
        raise MissingReleaseSnapshotError(
            f"Release {release_id!r} was already pruned from state.serving_releases; "
            "refusing to substitute current Serving release"
        )
    rel_scope, status, checksum, stored_counts = row
    if rel_scope != scope:
        raise CorruptReleaseSnapshotError(
            f"Release {release_id!r} belongs to {rel_scope!r}, expected {scope!r}"
        )
    if status not in {"PUBLISHED", "ROLLED_BACK"}:
        raise MissingReleaseSnapshotError(
            f"Release {release_id!r} has non-consumable status {status!r}"
        )
    if checksum != event["checksum_sha256"]:
        raise CorruptReleaseSnapshotError(
            f"Release {release_id!r} checksum mismatch: {checksum} != {event['checksum_sha256']}"
        )

    verified_counts: dict[str, int] = {}
    for spec in SPECS_BY_SCOPE[scope]:
        actual = pg_conn.execute(
            f"SELECT count(*) FROM {spec.pg_table} WHERE release_id = %s",
            (release_id,),
        ).fetchone()[0]
        expected = int((stored_counts or {}).get(spec.name, 0))
        if int(actual) != expected:
            raise MissingReleaseSnapshotError(
                f"Release {release_id!r} table {spec.name} incomplete ({actual} != {expected})"
            )
        verified_counts[spec.name] = int(actual)
    return verified_counts


def apply_release_event(
    pg_conn,
    *,
    consumer_group: str,
    event: dict[str, Any],
    claim_root: str | Path | None = None,
    require_claim_check: bool = False,
    verify_pg_release: bool = True,
    now_utc: datetime | None = None,
    handler: Callable[[dict[str, Any], VerifiedReleaseSnapshot | None], dict[str, Any]] | None = None,
    on_invalidate: Callable[[str, str | None, str, str], None] | None = None,
) -> dict[str, Any]:
    """Validate and apply one `serving.release.v1` event atomically into consumer state."""
    if not consumer_group or not consumer_group.strip():
        raise ValueError("consumer_group must be non-empty")
    verify_event_envelope(event)

    event_id = event["event_id"]
    scope = event["scope"]
    scope_seq = int(event["scope_seq"])
    action = event["action"]
    to_release_id = event["to_release_id"]
    from_release_id = event.get("from_release_id")
    tx_id = event["tx_id"]
    batch_scopes = list(event["batch_scopes"])

    # Fast idempotent check before loading any snapshot files.
    existing = pg_conn.execute(
        """
        SELECT status, result
        FROM state.serving_consumer_events
        WHERE consumer_group = %s AND event_id = %s
        """,
        (consumer_group, event_id),
    ).fetchone()
    if existing is not None:
        return {
            "status": "duplicate",
            "event_id": event_id,
            "scope": scope,
            "scope_seq": scope_seq,
            "previous_status": existing[0],
            "result": existing[1],
        }

    state_row = pg_conn.execute(
        """
        SELECT last_applied_seq, blocked_seq, blocked_event_id
        FROM state.serving_consumer_state
        WHERE consumer_group = %s AND scope = %s
        """,
        (consumer_group, scope),
    ).fetchone()
    last_seq = int(state_row[0]) if state_row else 0
    blocked_seq = int(state_row[1]) if (state_row and state_row[1] is not None) else None
    blocked_eid = state_row[2] if state_row else None

    if blocked_seq is not None and (scope_seq != blocked_seq or event_id != blocked_eid):
        raise ScopeBlockedError(
            f"Scope {scope!r} for group {consumer_group!r} is paused at blocked_seq={blocked_seq} "
            f"(event {blocked_eid}); refusing to advance to scope_seq={scope_seq}"
        )
    if scope_seq <= last_seq:
        raise ScopeBlockedError(
            f"Out-of-order stale sequence for {scope!r}: scope_seq={scope_seq} <= last_applied_seq={last_seq}"
        )
    if scope_seq != last_seq + 1:
        raise ScopeBlockedError(
            f"Sequence gap detected for {scope!r}: expected {last_seq + 1}, got {scope_seq}"
        )

    snapshot: VerifiedReleaseSnapshot | None = None
    verified_counts: dict[str, int] = dict(event["row_counts"])
    if os.getenv("SERVING_SELECTIVE_CLAIMS") == "1":
        require_claim_check = require_claim_check or needs_bundle(scope) or event.get("claim_check") is not None
        verify_pg_release = True
    if claim_root is not None and (event.get("claim_check") is not None or require_claim_check):
        snapshot = load_claim_check_bundle(claim_root, event, now_utc=now_utc)
        verified_counts = snapshot.row_counts
    elif require_claim_check:
        raise MissingReleaseSnapshotError("claim_root is required when require_claim_check=True")
    elif verify_pg_release:
        verified_counts = _verify_pinned_pg_release(pg_conn, event)

    custom_output = handler(event, snapshot) if handler is not None else {}

    invalidated_count = 0
    with pg_conn.transaction():
        # Distinct scopes lock distinct rows. Serialize the barrier across partitions.
        if len(batch_scopes) > 1:
            pg_conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"serving:batch:{consumer_group}:{tx_id}",),
            )
        pg_conn.execute(
            """
            INSERT INTO state.serving_consumer_state (consumer_group, scope, last_applied_seq)
            VALUES (%s, %s, 0)
            ON CONFLICT (consumer_group, scope) DO NOTHING
            """,
            (consumer_group, scope),
        )
        locked_state = pg_conn.execute(
            """
            SELECT last_applied_seq, blocked_seq, blocked_event_id
            FROM state.serving_consumer_state
            WHERE consumer_group = %s AND scope = %s
            FOR UPDATE
            """,
            (consumer_group, scope),
        ).fetchone()
        cur_last = int(locked_state[0])
        cur_blocked = int(locked_state[1]) if locked_state[1] is not None else None
        cur_blocked_eid = locked_state[2]
        if cur_blocked is not None and (scope_seq != cur_blocked or event_id != cur_blocked_eid):
            raise ScopeBlockedError(
                f"Scope {scope!r} blocked at seq={cur_blocked} inside transaction"
            )
        if scope_seq != cur_last + 1:
            raise ScopeBlockedError(
                f"Concurrent sequence mismatch for {scope!r}: expected {cur_last + 1}, got {scope_seq}"
            )

        if action == "ROLLBACK":
            reason_txt = event.get("reason") or f"Rolled back to {to_release_id}"
            inv = pg_conn.execute(
                """
                UPDATE state.serving_consumer_events
                SET status = 'INVALIDATED',
                    invalidated_at = now(),
                    invalidation_reason = %s
                WHERE consumer_group = %s
                  AND scope = %s
                  AND status = 'APPLIED'
                  AND action = 'PUBLISH'
                  AND release_id <> %s
                  AND (%s::text IS NULL OR release_id = %s OR scope_seq >= (
                      SELECT COALESCE(MAX(scope_seq), 0)
                      FROM state.serving_consumer_events
                      WHERE consumer_group = %s AND scope = %s AND release_id = %s
                  ))
                """,
                (
                    reason_txt,
                    consumer_group,
                    scope,
                    to_release_id,
                    from_release_id,
                    from_release_id,
                    consumer_group,
                    scope,
                    to_release_id,
                ),
            )
            invalidated_count = inv.rowcount or 0

        # Check multi-scope transaction barrier (`tx_id` + `batch_scopes`).
        done_scopes = {
            r[0]
            for r in pg_conn.execute(
                """
                SELECT scope FROM state.serving_consumer_events
                WHERE consumer_group = %s AND tx_id = %s AND status = 'APPLIED'
                """,
                (consumer_group, tx_id),
            ).fetchall()
        }
        done_scopes.add(scope)
        batch_complete = set(batch_scopes).issubset(done_scopes)

        result_doc = {
            "release_id": to_release_id,
            "action": action,
            "verified_via": "claim_check" if snapshot is not None else (
                "pg_release" if verify_pg_release else "envelope_only"
            ),
            "row_counts": verified_counts,
            "batch_scopes": batch_scopes,
            "batch_complete": batch_complete,
            "invalidated_events": invalidated_count,
            **custom_output,
        }

        pg_conn.execute(
            """
            INSERT INTO state.serving_consumer_events (
                consumer_group, event_id, tx_id, batch_scopes, scope, scope_seq,
                action, release_id, from_release_id, status, result
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'APPLIED', %s::jsonb)
            """,
            (
                consumer_group,
                event_id,
                tx_id,
                batch_scopes,
                scope,
                scope_seq,
                action,
                to_release_id,
                from_release_id,
                json.dumps(result_doc),
            ),
        )

        next_blocked_seq = None if cur_blocked == scope_seq else cur_blocked
        next_blocked_eid = None if cur_blocked == scope_seq else cur_blocked_eid
        pg_conn.execute(
            """
            UPDATE state.serving_consumer_state
            SET last_applied_seq = %s,
                blocked_seq = %s,
                blocked_event_id = %s,
                active_release_id = %s,
                updated_at = now()
            WHERE consumer_group = %s AND scope = %s
            """,
            (scope_seq, next_blocked_seq, next_blocked_eid, to_release_id, consumer_group, scope),
        )

    if action == "ROLLBACK" and on_invalidate is not None:
        on_invalidate(scope, from_release_id, to_release_id, event.get("reason") or "")

    return {
        "status": "applied",
        "event_id": event_id,
        "scope": scope,
        "scope_seq": scope_seq,
        "action": action,
        "release_id": to_release_id,
        "batch_complete": result_doc["batch_complete"],
        "invalidated_events": invalidated_count,
        "result": result_doc,
    }


def quarantine_to_dlq(
    pg_conn,
    producer: Any | None,
    *,
    consumer_group: str,
    raw_payload: dict[str, Any],
    exc: Exception,
    dlq_topic: str = DLQ_TOPIC,
) -> dict[str, Any]:
    """Send poison event notice to `serving.dlq.v1` (with ACK) and freeze only its scope at `scope_seq`."""
    event_id = str(raw_payload.get("event_id") or hashlib.sha256(json_bytes(raw_payload)).hexdigest())
    scope = str(raw_payload.get("scope") or "")
    seq = raw_payload.get("scope_seq")
    scope_seq = seq if type(seq) is int and 0 < seq < 2**63 else 0
    err_class = type(exc).__name__
    err_msg = str(exc)[:400]

    dlq_event = {
        "schema_version": SCHEMA_VERSION,
        "consumer_group": consumer_group,
        "event_id": event_id,
        "scope": scope or "unknown",
        "scope_seq": scope_seq,
        "error_class": err_class,
        "error_message": err_msg,
    }
    dlq_offset: int | None = None
    if "source_record" in raw_payload:
        dlq_event["source_record"] = raw_payload["source_record"]
    if producer is not None:
        _, dlq_offset = send_kafka_event(
            producer,
            dlq_topic,
            key=scope or event_id,
            event=dlq_event,
            partition=0,
        )

    if scope in VALID_SCOPES and scope_seq > 0:
        with pg_conn.transaction():
            pg_conn.execute(
                """
                INSERT INTO state.serving_consumer_dlq (
                    consumer_group, event_id, scope, scope_seq, payload,
                    error_class, error_message, dlq_offset, status
                ) VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s, 'OPEN')
                ON CONFLICT (consumer_group, event_id) DO UPDATE SET
                    error_class = EXCLUDED.error_class,
                    error_message = EXCLUDED.error_message,
                    dlq_offset = COALESCE(EXCLUDED.dlq_offset, state.serving_consumer_dlq.dlq_offset),
                    status = 'OPEN',
                    resolved_at = NULL
                """,
                (
                    consumer_group,
                    event_id,
                    scope,
                    scope_seq,
                    json.dumps(raw_payload),
                    err_class,
                    err_msg,
                    dlq_offset,
                ),
            )
            pg_conn.execute(
                """
                INSERT INTO state.serving_consumer_state (
                    consumer_group, scope, last_applied_seq, blocked_seq, blocked_event_id
                ) VALUES (%s, %s, 0, %s, %s)
                ON CONFLICT (consumer_group, scope) DO UPDATE SET
                    blocked_seq = COALESCE(state.serving_consumer_state.blocked_seq, EXCLUDED.blocked_seq),
                    blocked_event_id = COALESCE(state.serving_consumer_state.blocked_event_id, EXCLUDED.blocked_event_id),
                    updated_at = now()
                """,
                (consumer_group, scope, scope_seq, event_id),
            )

    return {
        "status": "dlq",
        "event_id": event_id,
        "scope": scope,
        "scope_seq": scope_seq,
        "error_class": err_class,
        "dlq_offset": dlq_offset,
    }


def resolve_dlq_event(
    pg_conn,
    *,
    consumer_group: str,
    event_id: str,
    action: str,
    claim_root: str | Path | None = None,
    require_claim_check: bool = False,
    verify_pg_release: bool = True,
    reason: str = "",
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Operator recovery CLI helper: replay a fixed DLQ event in-order or skip it with audit reason."""
    if action not in {"replay", "skip"}:
        raise ValueError(f"Unsupported DLQ resolution action: {action!r}")
    row = pg_conn.execute(
        """
        SELECT scope, scope_seq, payload, status
        FROM state.serving_consumer_dlq
        WHERE consumer_group = %s AND event_id = %s
        """,
        (consumer_group, event_id),
    ).fetchone()
    if row is None:
        raise ValueError(f"DLQ event {event_id!r} not found for group {consumer_group!r}")
    scope, scope_seq, payload, dlq_status = row
    if dlq_status != "OPEN":
        return {"status": "already_resolved", "event_id": event_id, "dlq_status": dlq_status}

    if action == "replay":
        applied = apply_release_event(
            pg_conn,
            consumer_group=consumer_group,
            event=payload,
            claim_root=claim_root,
            require_claim_check=require_claim_check,
            verify_pg_release=verify_pg_release,
            now_utc=now_utc,
        )
        with pg_conn.transaction():
            pg_conn.execute(
                """
                UPDATE state.serving_consumer_dlq
                SET status = 'REPLAYED',
                    resolution_reason = %s,
                    resolved_at = now()
                WHERE consumer_group = %s AND event_id = %s
                """,
                (reason or "Operator replay", consumer_group, event_id),
            )
            _refresh_scope_block_pointer(pg_conn, consumer_group, scope)
        return {"status": "replayed", "event_id": event_id, "scope": scope, "applied": applied}

    if not reason.strip():
        raise ValueError("Skipping a DLQ event requires a non-empty --reason for audit trail")

    with pg_conn.transaction():
        state_row = pg_conn.execute(
            """
            SELECT last_applied_seq
            FROM state.serving_consumer_state
            WHERE consumer_group = %s AND scope = %s
            FOR UPDATE
            """,
            (consumer_group, scope),
        ).fetchone()
        cur_last = int(state_row[0]) if state_row else 0
        if int(scope_seq) != cur_last + 1:
            raise ScopeBlockedError(
                f"Cannot skip scope_seq={scope_seq} while last_applied_seq={cur_last}"
            )
        pg_conn.execute(
            """
            INSERT INTO state.serving_consumer_events (
                consumer_group, event_id, tx_id, batch_scopes, scope, scope_seq,
                action, release_id, from_release_id, status, result, invalidation_reason
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'SKIPPED', %s::jsonb, %s)
            ON CONFLICT (consumer_group, event_id) DO NOTHING
            """,
            (
                consumer_group,
                event_id,
                str(payload.get("tx_id") or "dlq-skip"),
                list(payload.get("batch_scopes") or [scope]),
                scope,
                int(scope_seq),
                str(payload.get("action") or "PUBLISH"),
                str(payload.get("to_release_id") or "unknown"),
                payload.get("from_release_id"),
                json.dumps({"skipped_reason": reason.strip()}),
                reason.strip(),
            ),
        )
        pg_conn.execute(
            """
            UPDATE state.serving_consumer_dlq
            SET status = 'SKIPPED',
                resolution_reason = %s,
                resolved_at = now()
            WHERE consumer_group = %s AND event_id = %s
            """,
            (reason.strip(), consumer_group, event_id),
        )
        pg_conn.execute(
            """
            UPDATE state.serving_consumer_state
            SET last_applied_seq = %s,
                updated_at = now()
            WHERE consumer_group = %s AND scope = %s
            """,
            (int(scope_seq), consumer_group, scope),
        )
        _refresh_scope_block_pointer(pg_conn, consumer_group, scope)

    return {
        "status": "skipped",
        "event_id": event_id,
        "scope": scope,
        "scope_seq": int(scope_seq),
        "reason": reason.strip(),
    }


def _refresh_scope_block_pointer(pg_conn, consumer_group: str, scope: str) -> None:
    next_open = pg_conn.execute(
        """
        SELECT scope_seq, event_id
        FROM state.serving_consumer_dlq
        WHERE consumer_group = %s AND scope = %s AND status = 'OPEN'
        ORDER BY scope_seq ASC
        LIMIT 1
        """,
        (consumer_group, scope),
    ).fetchone()
    pg_conn.execute(
        """
        UPDATE state.serving_consumer_state
        SET blocked_seq = %s,
            blocked_event_id = %s,
            updated_at = now()
        WHERE consumer_group = %s AND scope = %s
        """,
        (
            int(next_open[0]) if next_open else None,
            next_open[1] if next_open else None,
            consumer_group,
            scope,
        ),
    )


def consume_release_events(
    pg_conn,
    *,
    consumer_group: str,
    consumer: Any | None = None,
    dlq_producer: Any | None = None,
    bootstrap_servers: str | None = None,
    topic: str = RELEASE_TOPIC,
    dlq_topic: str = DLQ_TOPIC,
    claim_root: str | Path | None = None,
    require_claim_check: bool = False,
    verify_pg_release: bool = True,
    max_messages: int = 20,
    poll_timeout_sec: float = 2.0,
    now_utc: datetime | None = None,
    fault: str | None = None,
) -> dict[str, Any]:
    """Poll `serving.release.v1`, persist idempotent state before synchronous offset commit, and isolate poison messages."""
    try:
        from confluent_kafka import TopicPartition as _TopicPartition
    except ModuleNotFoundError:
        @dataclass(frozen=True)
        class _TopicPartition:  # type: ignore[no-redef]
            topic: str
            partition: int
            offset: int = -1

    pg_conn.execute("SET TIME ZONE 'UTC'")
    own_consumer = consumer is None
    own_producer = dlq_producer is None
    if consumer is None:
        from confluent_kafka import Consumer

        servers = bootstrap_servers or os.environ["KAFKA_BOOTSTRAP"]
        consumer = Consumer({
            "bootstrap.servers": servers,
            "group.id": consumer_group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        })
        consumer.subscribe([topic])

    applied: list[dict[str, Any]] = []
    duplicates: list[str] = []
    dlq_routed: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    paused_partitions: list[Any] = []

    try:
        for _ in range(max(1, int(max_messages))):
            msg = consumer.poll(poll_timeout_sec)
            if msg is None:
                break
            if msg.error():
                raise RuntimeError(f"Kafka consumer poll error: {msg.error()}")

            tp = _TopicPartition(msg.topic(), msg.partition(), msg.offset())
            payload = None
            raw_bytes = msg.value()
            try:
                if not isinstance(raw_bytes, (bytes, bytearray)):
                    raise CorruptReleaseSnapshotError("Empty or non-bytes Kafka payload")
                payload = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise CorruptReleaseSnapshotError("Expected a JSON object")
                key_bytes = msg.key()
                key_str = key_bytes.decode("utf-8") if isinstance(key_bytes, (bytes, bytearray)) else ""
                if key_str and payload.get("scope") and key_str != payload.get("scope"):
                    raise CorruptReleaseSnapshotError(
                        f"Kafka key {key_str!r} != payload scope {payload.get('scope')!r}"
                    )

                outcome = apply_release_event(
                    pg_conn,
                    consumer_group=consumer_group,
                    event=payload,
                    claim_root=claim_root,
                    require_claim_check=require_claim_check,
                    verify_pg_release=verify_pg_release,
                    now_utc=now_utc,
                )
                if fault == "after_db_before_offset_commit":
                    raise InjectedOutboxFault("after_db_before_offset_commit")

                _commit_message_sync(consumer, msg)
                if outcome["status"] == "duplicate":
                    duplicates.append(outcome["event_id"])
                else:
                    applied.append(outcome)

            except InjectedOutboxFault:
                raise
            except ScopeBlockedError as exc:
                # Scope is paused at an earlier DLQ gap: seek back & pause ONLY this partition
                # so other scopes on their own partitions continue advancing!
                blocked.append({
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "reason": str(exc),
                })
                if hasattr(consumer, "seek"):
                    consumer.seek(tp)
                if hasattr(consumer, "pause"):
                    part_only = _TopicPartition(msg.topic(), msg.partition())
                    consumer.pause([part_only])
                    paused_partitions.append(part_only)
            except (ReleaseSnapshotError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                if dlq_producer is None:
                    dlq_producer = build_kafka_producer(bootstrap_servers)
                # Keep valid envelopes byte-for-byte replayable. An undecodable record
                # has no trustworthy scope, so identify it only by Kafka coordinates.
                bad_doc = payload if isinstance(payload, dict) and payload.get("event_id") else {
                    "source_record": {
                        "topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
                    }
                }
                dlq_info = quarantine_to_dlq(
                    pg_conn,
                    dlq_producer,
                    consumer_group=consumer_group,
                    raw_payload=bad_doc,
                    exc=exc,
                    dlq_topic=dlq_topic,
                )
                _commit_message_sync(consumer, msg)
                dlq_routed.append(dlq_info)

        return {
            "status": "ok" if not (dlq_routed or blocked) else "degraded",
            "consumer_group": consumer_group,
            "applied": len(applied),
            "duplicates": len(duplicates),
            "dlq": len(dlq_routed),
            "blocked": len(blocked),
            "events": applied,
            "dlq_events": dlq_routed,
            "blocked_events": blocked,
        }
    finally:
        if paused_partitions and not own_consumer and hasattr(consumer, "resume"):
            try:
                consumer.resume(paused_partitions)
            except Exception:
                pass
        if own_producer and dlq_producer is not None and hasattr(dlq_producer, "flush"):
            try:
                dlq_producer.flush(2.0)
            except Exception:
                pass
        if own_consumer and consumer is not None and hasattr(consumer, "close"):
            consumer.close()


def _commit_message_sync(consumer: Any, msg: Any) -> None:
    offsets = consumer.commit(message=msg, asynchronous=False)
    expected = msg.offset() + 1
    if not offsets or any(
        getattr(p, "error", None) or p.offset != expected for p in offsets
    ):
        raise RuntimeError(f"Synchronous Kafka offset commit failed at offset {msg.offset()}")


# =============================================================================
# 5. Backlog Age SLA & Outbox Health Summary
# =============================================================================


def outbox_health(
    pg_conn,
    *,
    max_pending_age_seconds: float = 900.0,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Inspect outbox backlog age, retry pressure, and open DLQ pauses across all 4 scopes."""
    now = _now_utc(now_utc)
    rows = pg_conn.execute(
        """
        SELECT
            scope,
            count(*) FILTER (WHERE status = 'PENDING') AS pending_count,
            count(*) FILTER (WHERE status = 'ACKED') AS acked_count,
            min(created_at) FILTER (WHERE status = 'PENDING') AS oldest_pending_at,
            max(attempts) FILTER (WHERE status = 'PENDING') AS max_pending_attempts
        FROM state.serving_outbox
        GROUP BY scope
        ORDER BY scope
        """
    ).fetchall()

    by_scope: dict[str, dict[str, Any]] = {}
    issues: list[str] = []
    max_age = 0.0
    total_pending = 0

    for scope, pending_cnt, acked_cnt, oldest_at, max_att in rows:
        p_cnt = int(pending_cnt or 0)
        total_pending += p_cnt
        age_sec = (
            max(0.0, (now - oldest_at.astimezone(UTC)).total_seconds())
            if (p_cnt > 0 and oldest_at is not None)
            else 0.0
        )
        max_age = max(max_age, age_sec)
        if p_cnt > 0 and age_sec > float(max_pending_age_seconds):
            issues.append(
                f"outbox_pending_age_seconds[{scope}]={round(age_sec, 1)}>{max_pending_age_seconds}"
            )
        by_scope[scope] = {
            "pending": p_cnt,
            "acked": int(acked_cnt or 0),
            "oldest_pending_age_seconds": round(age_sec, 2),
            "max_pending_attempts": int(max_att or 0),
        }

    open_dlq = pg_conn.execute(
        """
        SELECT consumer_group, scope, count(*), min(scope_seq)
        FROM state.serving_consumer_dlq
        WHERE status = 'OPEN'
        GROUP BY consumer_group, scope
        ORDER BY consumer_group, scope
        """
    ).fetchall()
    dlq_items = []
    for grp, sc, cnt, min_seq in open_dlq:
        issues.append(f"open_dlq[{grp}:{sc}]=seq:{min_seq}({cnt})")
        dlq_items.append({
            "consumer_group": grp,
            "scope": sc,
            "open_count": int(cnt),
            "blocked_at_seq": int(min_seq),
        })

    return {
        "status": "healthy" if not issues else "degraded",
        "evaluated_at_utc": now.isoformat(),
        "total_pending": total_pending,
        "max_pending_age_seconds": round(max_age, 2),
        "sla_seconds": float(max_pending_age_seconds),
        "scopes": by_scope,
        "open_dlq": dlq_items,
        "issues": issues,
    }
