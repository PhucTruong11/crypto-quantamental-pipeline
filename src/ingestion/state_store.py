"""Project-identity guarded state; no owner/admin fallback on denied access."""
import json
import os
import uuid
from datetime import UTC, datetime, timedelta

from src.common.config import ROOT, identifier
from src.common.lake_writer import atomic_write
from src.ingestion.universe import build_snapshot, membership_changes

try:
    from infra.runtime.db import connect
except ModuleNotFoundError as exc:
    if exc.name not in {"infra", "infra.runtime"}:
        raise
    from db import connect  # Runtime image exposes the same canonical guard at /app/db.py.

__all__ = [
    "GAP_STATUSES",
    "OPEN_GAP_STATUSES",
    "StateStore",
    "airflow_context",
    "connect",
    "summarize_attempt_rows",
]

VALID_EVENT_STATUSES = frozenset({"queued", "running", "success", "failed", "skipped", "partial"})
TERMINAL_EVENT_STATUSES = frozenset({"success", "failed", "skipped", "partial"})
GAP_STATUSES = frozenset({"DETECTED", "RETRYING", "RESOLVED", "CONFIRMED_UNAVAILABLE", "MANUAL_REVIEW"})
OPEN_GAP_STATUSES = frozenset({"DETECTED", "RETRYING", "MANUAL_REVIEW"})


def airflow_context() -> dict[str, object]:
    """Read standard Airflow task context env vars when running under Airflow."""
    raw_try = os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "").strip()
    attempt = int(raw_try) if raw_try.isdigit() and int(raw_try) >= 1 else 1
    return {
        "dag_id": os.environ.get("AIRFLOW_CTX_DAG_ID") or None,
        "dag_run_id": os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or None,
        "airflow_task_id": os.environ.get("AIRFLOW_CTX_TASK_ID") or None,
        "attempt_no": attempt,
    }


def _as_utc(value: datetime | None) -> datetime | None:
    """Normalize PostgreSQL session-timezone datetimes to explicit UTC at the read boundary (R24)."""
    if value is None:
        return None
    if value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _check_utc(value: datetime | None, label: str) -> datetime | None:
    if value is None:
        return None
    if value.utcoffset() != timedelta(0):
        raise ValueError(f"{label} must be explicit UTC")
    return value


def summarize_attempt_rows(events: list[dict[str, object]]) -> dict[tuple[str, str, str], dict[str, object]]:
    """Aggregate canonical row counts without double-counting retries.

    Groups by (scope_key, dataset, symbol) where scope_key prefers dag_run_id when
    present (so retries of the same Airflow run share one scope) and falls back to run_id.
    Failed attempts remain in `attempts`, while `rows_written` reflects only the latest
    attempt that reached a terminal state.
    """
    grouped: dict[tuple[str, str, str], list[dict[str, object]]] = {}
    for ev in events:
        scope_key = str(ev.get("dag_run_id") or ev["run_id"])
        key = (scope_key, str(ev["dataset"]), str(ev["symbol"]))
        grouped.setdefault(key, []).append(ev)

    summary: dict[tuple[str, str, str], dict[str, object]] = {}
    for key, items in grouped.items():
        ordered = sorted(items, key=lambda x: (int(x.get("attempt_no", 1)), int(x.get("event_id", 0))))
        terminals = [e for e in ordered if e["status"] in TERMINAL_EVENT_STATUSES]
        latest = terminals[-1] if terminals else ordered[-1]
        failed_attempts = sorted({int(e.get("attempt_no", 1)) for e in ordered if e["status"] == "failed"})
        summary[key] = {
            "scope_key": key[0],
            "dataset": key[1],
            "symbol": key[2],
            "latest_status": latest["status"],
            "latest_attempt": int(latest.get("attempt_no", 1)),
            "failed_attempts": failed_attempts,
            "total_attempts": len({int(e.get("attempt_no", 1)) for e in ordered}),
            "rows_received": int(latest.get("rows_received", 0)),
            "rows_written": int(latest.get("rows_written", 0)),
            "rows_rejected": int(latest.get("rows_rejected", 0)),
            "watermark_before": ordered[0].get("watermark_before"),
            "watermark_after": latest.get("watermark_after"),
            "manifest_ref": latest.get("manifest_ref"),
            "release_id": latest.get("release_id"),
        }
    return summary


class StateStore:
    def __init__(self, connection, prefix=""):
        self.connection = connection
        self.prefix = identifier(prefix) if prefix else ""

    def table(self, name):
        return f"state.{self.prefix}{name}"

    def migrate(self) -> list[str]:
        """Apply all additive SQL state migrations explicitly (R19)."""
        applied: list[str] = []
        with self.connection.transaction():
            for path in sorted((ROOT / "sql/state").glob("*.sql")):
                self.connection.execute(path.read_text(encoding="utf-8").replace("{prefix}", self.prefix))
                applied.append(path.name)
        return applied

    def is_migrated(self) -> bool:
        """Check whether all core v0.0.5 state tables and dual-watermark columns exist."""
        required = (
            "ingestion_scope",
            "ingestion_watermark",
            "ingestion_task_state",
            "ingestion_task_events",
            "pipeline_run_log",
            "universe_version",
            "universe_selection",
            "replay_runs",
            "known_gaps",
        )
        for name in required:
            if not self.connection.execute("SELECT to_regclass(%s) IS NOT NULL", (self.table(name),)).fetchone()[0]:
                return False
        cols = {
            r[0]
            for r in self.connection.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='state' AND table_name=%s",
                (f"{self.prefix}ingestion_watermark",),
            ).fetchall()
        }
        return {"observed_watermark", "complete_watermark"} <= cols

    def acquire(self, lake_root, *, auto_migrate: bool = False):
        locked = self.connection.execute("SELECT pg_try_advisory_lock(hashtextextended('crypto_quant:ingestion',0))").fetchone()[0]
        if not locked:
            raise RuntimeError("Another Crypto ingestion writer owns the database lock")
        identity_file = lake_root / ".lake-id"
        if not identity_file.exists():
            atomic_write(identity_file, uuid.uuid4().hex.encode())
        lake_id = uuid.UUID(identity_file.read_text().strip()).hex
        if not self.is_migrated():
            if auto_migrate or os.environ.get("CRYPTO_QUANT_AUTO_MIGRATE") == "1":
                self.migrate()
            else:
                raise RuntimeError(
                    "State schema not migrated; run 'python -m src.ingestion.state_store migrate' first"
                )
        with self.connection.transaction():
            self.connection.execute(f"INSERT INTO {self.table('ingestion_scope')} (lake_id) VALUES (%s) ON CONFLICT DO NOTHING", (lake_id,))
            bound = self.connection.execute(f"SELECT lake_id FROM {self.table('ingestion_scope')}").fetchone()[0]
            if bound != lake_id:
                raise ValueError("State prefix is bound to another lake; use a separate prefix")

    def get_watermark(self, symbol, dataset):
        row = self.connection.execute(f"SELECT last_bar_ts FROM {self.table('ingestion_watermark')} WHERE symbol=%s AND dataset=%s", (symbol, dataset)).fetchone()
        return row[0].astimezone(UTC) if row and row[0] is not None else None

    def get_watermarks(self, symbol: str, dataset: str) -> dict[str, object] | None:
        row = self.connection.execute(
            f"""SELECT last_bar_ts, COALESCE(observed_watermark, last_bar_ts),
                       complete_watermark, status
                FROM {self.table('ingestion_watermark')}
                WHERE symbol=%s AND dataset=%s""",
            (symbol, dataset),
        ).fetchone()
        if not row:
            return None
        return {
            "last_bar_ts": row[0].astimezone(UTC) if row[0] is not None else None,
            "observed_watermark": row[1].astimezone(UTC) if row[1] is not None else None,
            "complete_watermark": row[2].astimezone(UTC) if row[2] is not None else None,
            "status": row[3],
        }

    def get_observed_watermark(self, symbol: str, dataset: str) -> datetime | None:
        wms = self.get_watermarks(symbol, dataset)
        return wms["observed_watermark"] if wms else None

    def get_complete_watermark(self, symbol: str, dataset: str) -> datetime | None:
        wms = self.get_watermarks(symbol, dataset)
        return wms["complete_watermark"] if wms else None

    def begin(self, run_id):
        self.connection.execute(f"INSERT INTO {self.table('pipeline_run_log')} (run_id,status) VALUES (%s,'running')", (run_id,))

    def activate_universe(self, snapshot, run_id):
        if build_snapshot(snapshot["assets"]) != snapshot:
            raise ValueError("Universe snapshot checksum mismatch")
        current = {a["symbol"] for a in snapshot["assets"]}
        with self.connection.transaction():
            previous = self.connection.execute(f"""SELECT s.selection_seq,s.universe_version,
                s.observed_at,s.run_id,v.snapshot FROM {self.table('universe_selection')} s
                JOIN {self.table('universe_version')} v ON v.version=s.universe_version
                ORDER BY s.selection_seq DESC LIMIT 1""").fetchone()
            if previous and previous[1] == snapshot["version"]:
                if previous[4] != snapshot:
                    raise ValueError("Stored universe snapshot differs from its version")
                row, changes = previous[:4], membership_changes(current, current, current)
            else:
                seen = {r[0] for r in self.connection.execute(f"""SELECT DISTINCT member->>'symbol'
                    FROM {self.table('universe_version')} v
                    CROSS JOIN LATERAL jsonb_array_elements(v.snapshot->'assets') AS member""").fetchall()}
                prior = {a["symbol"] for a in previous[4]["assets"]} if previous else set()
                changes = membership_changes(prior, current, seen)
                self.connection.execute(f"INSERT INTO {self.table('universe_version')} (version,snapshot) VALUES (%s,%s::jsonb) ON CONFLICT DO NOTHING",
                    (snapshot["version"], json.dumps(snapshot)))
                stored = self.connection.execute(f"SELECT snapshot FROM {self.table('universe_version')} WHERE version=%s", (snapshot["version"],)).fetchone()[0]
                if stored != snapshot:
                    raise ValueError("Immutable stored universe version collision")
                row = self.connection.execute(f"""INSERT INTO {self.table('universe_selection')}
                    (universe_version,run_id,changes) VALUES (%s,%s,%s::jsonb)
                    RETURNING selection_seq,universe_version,observed_at,run_id""",
                    (snapshot["version"], run_id, json.dumps(changes))).fetchone()
        return {"selection_seq": row[0], "universe_version": row[1],
                "effective_from": row[2].astimezone(UTC).isoformat(), "selected_by_run": row[3], **changes}

    def record(
        self,
        run_id,
        symbol,
        dataset,
        status,
        rows,
        detail,
        watermark=None,
        *,
        observed_watermark: datetime | None = None,
        complete_watermark: datetime | None = None,
    ):
        for label, value in (
            ("Watermark", watermark),
            ("observed_watermark", observed_watermark),
            ("complete_watermark", complete_watermark),
        ):
            if value is not None and value.utcoffset() != timedelta(0):
                raise ValueError(f"{label} must be UTC")
        with self.connection.transaction():
            if status in {"stale", "delisted"}:
                self.connection.execute(
                    f"UPDATE {self.table('ingestion_watermark')} SET status=%s WHERE symbol=%s AND dataset=%s",
                    (status, symbol, dataset),
                )
            elif status == "ok" and (watermark is not None or observed_watermark is not None or complete_watermark is not None):
                obs = observed_watermark or watermark or complete_watermark
                # R21: Never replace an omitted complete_watermark with observed_watermark when
                # observed_watermark was passed explicitly (only legacy single-arg watermark sets both).
                if complete_watermark is not None:
                    comp = complete_watermark
                elif observed_watermark is None and watermark is not None:
                    comp = watermark
                else:
                    comp = None
                if comp is not None:
                    self.connection.execute(
                        f"""INSERT INTO {self.table('ingestion_watermark')} AS previous
                            (symbol, dataset, last_bar_ts, observed_watermark, complete_watermark, status)
                            VALUES (%s, %s, %s, %s, %s, 'active')
                            ON CONFLICT(symbol, dataset) DO UPDATE SET
                                last_bar_ts = GREATEST(previous.last_bar_ts, EXCLUDED.last_bar_ts),
                                observed_watermark = GREATEST(
                                    COALESCE(previous.observed_watermark, previous.last_bar_ts),
                                    EXCLUDED.observed_watermark
                                ),
                                complete_watermark = GREATEST(
                                    previous.complete_watermark,
                                    EXCLUDED.complete_watermark
                                ),
                                last_success_at = now(),
                                status = 'active'""",
                        (symbol, dataset, comp, obs, comp),
                    )
                else:
                    self.connection.execute(
                        f"""UPDATE {self.table('ingestion_watermark')}
                            SET observed_watermark = GREATEST(COALESCE(observed_watermark, last_bar_ts), %s),
                                last_success_at = now()
                            WHERE symbol=%s AND dataset=%s""",
                        (obs, symbol, dataset),
                    )
            elif status == "degraded" and (observed_watermark is not None or complete_watermark is not None):
                obs = observed_watermark or complete_watermark
                comp = complete_watermark
                if comp is not None:
                    self.connection.execute(
                        f"""INSERT INTO {self.table('ingestion_watermark')} AS previous
                            (symbol, dataset, last_bar_ts, observed_watermark, complete_watermark, status)
                            VALUES (%s, %s, %s, %s, %s, 'degraded')
                            ON CONFLICT(symbol, dataset) DO UPDATE SET
                                last_bar_ts = GREATEST(previous.last_bar_ts, EXCLUDED.last_bar_ts),
                                observed_watermark = GREATEST(
                                    COALESCE(previous.observed_watermark, previous.last_bar_ts),
                                    EXCLUDED.observed_watermark
                                ),
                                complete_watermark = GREATEST(
                                    previous.complete_watermark,
                                    EXCLUDED.complete_watermark
                                ),
                                last_success_at = now(),
                                status = 'degraded'""",
                        (symbol, dataset, comp, obs, comp),
                    )
                else:
                    existing = self.get_watermarks(symbol, dataset)
                    if existing is None:
                        self.connection.execute(
                            f"""INSERT INTO {self.table('ingestion_watermark')}
                                (symbol, dataset, last_bar_ts, observed_watermark, complete_watermark, status)
                                VALUES (%s, %s, %s, %s, NULL, 'degraded')""",
                            (symbol, dataset, obs, obs),
                        )
                    else:
                        self.connection.execute(
                            f"""UPDATE {self.table('ingestion_watermark')}
                                SET observed_watermark = GREATEST(COALESCE(observed_watermark, last_bar_ts), %s),
                                    last_success_at = now(),
                                    status = 'degraded'
                                WHERE symbol=%s AND dataset=%s""",
                            (obs, symbol, dataset),
                        )
            self.connection.execute(f"""INSERT INTO {self.table('ingestion_task_state')}
                (run_id,symbol,dataset,status,rows_written,detail) VALUES (%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT(run_id,symbol,dataset) DO UPDATE SET status=EXCLUDED.status,
                rows_written=EXCLUDED.rows_written,detail=EXCLUDED.detail,finished_at=now()""",
                (run_id, symbol, dataset, status, rows, json.dumps(detail, default=str)))

    def record_gap(
        self,
        *,
        symbol: str,
        venue: str,
        interval: str,
        dataset: str,
        bar_ts: datetime,
        reason: str = "missing_candle",
        detected_at: datetime | None = None,
        next_retry_at: datetime | None = None,
        detail: dict[str, object] | None = None,
    ) -> None:
        ts = _check_utc(bar_ts, "bar_ts")
        now_ts = _check_utc(detected_at, "detected_at") if detected_at is not None else datetime.now(UTC)
        retry_ts = _check_utc(next_retry_at, "next_retry_at") if next_retry_at is not None else (now_ts + timedelta(hours=1))
        with self.connection.transaction():
            self.connection.execute(
                f"""INSERT INTO {self.table('known_gaps')} (
                    symbol, venue, interval, dataset, bar_ts,
                    first_detected_at, last_checked_at, retry_count,
                    next_retry_at, reason, status, resolved_at, detail
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 0, %s, %s, 'DETECTED', NULL, %s::jsonb)
                ON CONFLICT (symbol, venue, interval, bar_ts) DO UPDATE SET
                    first_detected_at = CASE WHEN {self.table('known_gaps')}.status = 'RESOLVED'
                        THEN EXCLUDED.first_detected_at ELSE {self.table('known_gaps')}.first_detected_at END,
                    retry_count = CASE WHEN {self.table('known_gaps')}.status = 'RESOLVED'
                        THEN 0 ELSE {self.table('known_gaps')}.retry_count END,
                    last_checked_at = EXCLUDED.last_checked_at,
                    reason = EXCLUDED.reason,
                    status = CASE
                        WHEN {self.table('known_gaps')}.status = 'RESOLVED' THEN 'DETECTED'
                        ELSE {self.table('known_gaps')}.status
                    END,
                    resolved_at = CASE
                        WHEN {self.table('known_gaps')}.status = 'RESOLVED' THEN NULL
                        ELSE {self.table('known_gaps')}.resolved_at
                    END,
                    next_retry_at = COALESCE({self.table('known_gaps')}.next_retry_at, EXCLUDED.next_retry_at),
                    detail = EXCLUDED.detail""",
                (symbol, venue, interval, dataset, ts, now_ts, now_ts, retry_ts, reason, json.dumps(detail or {}, default=str)),
            )

    def mark_gap_retrying(
        self,
        *,
        symbol: str,
        venue: str,
        interval: str,
        bar_ts: datetime,
        next_retry_at: datetime,
        reason: str | None = None,
        now: datetime | None = None,
    ) -> int:
        ts = _check_utc(bar_ts, "bar_ts")
        now_ts = _check_utc(now, "now") if now is not None else datetime.now(UTC)
        retry_ts = _check_utc(next_retry_at, "next_retry_at")
        with self.connection.transaction():
            row = self.connection.execute(
                f"""UPDATE {self.table('known_gaps')}
                    SET retry_count = retry_count + 1,
                        status = 'RETRYING',
                        last_checked_at = %s,
                        next_retry_at = %s,
                        reason = COALESCE(%s, reason)
                    WHERE symbol=%s AND venue=%s AND interval=%s AND bar_ts=%s
                      AND status IN ('DETECTED', 'RETRYING')
                    RETURNING retry_count""",
                (now_ts, retry_ts, reason, symbol, venue, interval, ts),
            ).fetchone()
        return int(row[0]) if row else 0

    def resolve_gap(
        self,
        *,
        symbol: str,
        venue: str,
        interval: str,
        bar_ts: datetime,
        resolved_at: datetime | None = None,
        reason: str | None = None,
    ) -> bool:
        ts = _check_utc(bar_ts, "bar_ts")
        now_ts = _check_utc(resolved_at, "resolved_at") if resolved_at is not None else datetime.now(UTC)
        with self.connection.transaction():
            cur = self.connection.execute(
                f"""UPDATE {self.table('known_gaps')}
                    SET status = 'RESOLVED',
                        detail = detail || jsonb_build_object('recovery', 'BRONZE_RECOVERED'),
                        resolved_at = %s,
                        last_checked_at = %s,
                        next_retry_at = NULL,
                        reason = COALESCE(%s, reason)
                    WHERE symbol=%s AND venue=%s AND interval=%s AND bar_ts=%s
                      AND status <> 'RESOLVED'""",
                (now_ts, now_ts, reason, symbol, venue, interval, ts),
            )
        return bool(cur.rowcount)

    def escalate_gap(
        self,
        *,
        symbol: str,
        venue: str,
        interval: str,
        bar_ts: datetime,
        status: str,
        reason: str,
        now: datetime | None = None,
    ) -> bool:
        if status not in {"MANUAL_REVIEW", "CONFIRMED_UNAVAILABLE"}:
            raise ValueError("Escalation status must be MANUAL_REVIEW or CONFIRMED_UNAVAILABLE")
        ts = _check_utc(bar_ts, "bar_ts")
        now_ts = _check_utc(now, "now") if now is not None else datetime.now(UTC)
        with self.connection.transaction():
            cur = self.connection.execute(
                f"""UPDATE {self.table('known_gaps')}
                    SET status = %s,
                        reason = %s,
                        last_checked_at = %s,
                        next_retry_at = NULL
                    WHERE symbol=%s AND venue=%s AND interval=%s AND bar_ts=%s
                      AND status <> 'RESOLVED'""",
                (status, reason, now_ts, symbol, venue, interval, ts),
            )
        return bool(cur.rowcount)

    def list_gaps(
        self,
        *,
        status: str | tuple[str, ...] | None = None,
        symbol: str | None = None,
        dataset: str | None = None,
        due_before: datetime | None = None,
        limit: int = 500,
    ) -> list[dict[str, object]]:
        clauses, params = [], []
        if status is not None:
            statuses = (status,) if isinstance(status, str) else tuple(status)
            if any(s not in GAP_STATUSES for s in statuses):
                raise ValueError(f"Invalid gap status filter: {statuses}")
            clauses.append("status = ANY(%s)")
            params.append(list(statuses))
        if symbol is not None:
            clauses.append("symbol=%s")
            params.append(symbol)
        if dataset is not None:
            clauses.append("dataset=%s")
            params.append(dataset)
        if due_before is not None:
            clauses.append("next_retry_at IS NOT NULL AND next_retry_at <= %s")
            params.append(_check_utc(due_before, "due_before"))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        cols = (
            "symbol", "venue", "interval", "dataset", "bar_ts",
            "first_detected_at", "last_checked_at", "retry_count",
            "next_retry_at", "reason", "status", "resolved_at", "detail",
        )
        order = "next_retry_at, " if due_before is not None else ""
        rows = self.connection.execute(
            f"SELECT {', '.join(cols)} FROM {self.table('known_gaps')}{where} "
            f"ORDER BY {order}bar_ts ASC, symbol ASC LIMIT %s",
            (*params, int(limit)),
        ).fetchall()
        ts_cols = {"bar_ts", "first_detected_at", "last_checked_at", "next_retry_at", "resolved_at"}
        return [
            {k: (_as_utc(v) if k in ts_cols else v) for k, v in zip(cols, r, strict=True)}
            for r in rows
        ]

    def earliest_open_gap(self, symbol: str, dataset: str) -> datetime | None:
        row = self.connection.execute(
            f"""SELECT min(bar_ts) FROM {self.table('known_gaps')}
                WHERE symbol=%s AND dataset=%s AND status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW')""",
            (symbol, dataset),
        ).fetchone()
        return _as_utc(row[0]) if row and row[0] is not None else None

    def sync_ingestion_health(
        self,
        *,
        run_id: str | None = None,
        health_state: str | None = None,
        coverage_pct: float | None = None,
        healthy_tasks: int | None = None,
        configured_tasks: int | None = None,
        now_utc: datetime | None = None,
    ) -> None:
        """Persist sanitized aggregate ingestion & gap counts for read-only Serving/Exporter (R26)."""
        if not self.connection.execute("SELECT to_regclass('state.serving_ingestion_health') IS NOT NULL").fetchone()[0]:
            return
        ref = _as_utc(now_utc) if now_utc is not None else datetime.now(UTC)
        counts = self.connection.execute(
            f"""SELECT
                count(*) FILTER (WHERE status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW')),
                count(*) FILTER (WHERE status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW') AND first_detected_at <= %s - interval '3 hours'),
                count(*) FILTER (WHERE status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW') AND first_detected_at <= %s - interval '6 hours'),
                count(*) FILTER (WHERE status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW') AND first_detected_at <= %s - interval '24 hours'),
                count(*) FILTER (WHERE status = 'MANUAL_REVIEW'),
                count(*) FILTER (WHERE status = 'RESOLVED' AND resolved_at >= %s - interval '24 hours')
            FROM {self.table('known_gaps')}""",
            (ref, ref, ref, ref),
        ).fetchone()
        with self.connection.transaction():
            self.connection.execute(
                """INSERT INTO state.serving_ingestion_health (
                    singleton, latest_run_id, latest_health_state, latest_coverage_pct,
                    healthy_tasks, configured_tasks,
                    open_gaps_total, open_gaps_over_3h, open_gaps_over_6h, open_gaps_over_24h,
                    manual_review_gaps, resolved_gaps_24h, updated_at
                ) VALUES (true, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (singleton) DO UPDATE SET
                    latest_run_id = COALESCE(EXCLUDED.latest_run_id, state.serving_ingestion_health.latest_run_id),
                    latest_health_state = COALESCE(EXCLUDED.latest_health_state, state.serving_ingestion_health.latest_health_state),
                    latest_coverage_pct = COALESCE(EXCLUDED.latest_coverage_pct, state.serving_ingestion_health.latest_coverage_pct),
                    healthy_tasks = COALESCE(EXCLUDED.healthy_tasks, state.serving_ingestion_health.healthy_tasks),
                    configured_tasks = COALESCE(EXCLUDED.configured_tasks, state.serving_ingestion_health.configured_tasks),
                    open_gaps_total = EXCLUDED.open_gaps_total,
                    open_gaps_over_3h = EXCLUDED.open_gaps_over_3h,
                    open_gaps_over_6h = EXCLUDED.open_gaps_over_6h,
                    open_gaps_over_24h = EXCLUDED.open_gaps_over_24h,
                    manual_review_gaps = EXCLUDED.manual_review_gaps,
                    resolved_gaps_24h = EXCLUDED.resolved_gaps_24h,
                    updated_at = EXCLUDED.updated_at""",
                (
                    run_id, health_state, coverage_pct, healthy_tasks, configured_tasks,
                    int(counts[0]), int(counts[1]), int(counts[2]), int(counts[3]),
                    int(counts[4]), int(counts[5]), ref,
                ),
            )

    def append_task_event(
        self,
        *,
        run_id: str,
        source: str,
        dataset: str,
        symbol: str,
        status: str,
        attempt_no: int | None = None,
        dag_id: str | None = None,
        dag_run_id: str | None = None,
        airflow_task_id: str | None = None,
        window_start_utc: datetime | None = None,
        window_end_utc: datetime | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        duration_ms: int | None = None,
        rows_received: int = 0,
        rows_written: int = 0,
        rows_rejected: int = 0,
        watermark_before: datetime | None = None,
        watermark_after: datetime | None = None,
        error_code: str | None = None,
        error_reason: str | None = None,
        manifest_ref: str | None = None,
        release_id: str | None = None,
    ) -> int:
        if status not in VALID_EVENT_STATUSES:
            raise ValueError(f"Unsupported task event status: {status}")
        ctx = airflow_context()
        eff_attempt = attempt_no if attempt_no is not None else int(ctx["attempt_no"])
        if eff_attempt < 1:
            raise ValueError("attempt_no must be >= 1")
        _check_utc(window_start_utc, "window_start_utc")
        _check_utc(window_end_utc, "window_end_utc")
        _check_utc(watermark_before, "watermark_before")
        _check_utc(watermark_after, "watermark_after")
        row = self.connection.execute(
            f"""INSERT INTO {self.table('ingestion_task_events')} (
                run_id, dag_id, dag_run_id, airflow_task_id, attempt_no,
                source, dataset, symbol, window_start_utc, window_end_utc,
                status, started_at, finished_at, duration_ms,
                rows_received, rows_written, rows_rejected,
                watermark_before, watermark_after, error_code, error_reason,
                manifest_ref, release_id
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s
            ) RETURNING event_id""",
            (
                run_id,
                dag_id if dag_id is not None else ctx["dag_id"],
                dag_run_id if dag_run_id is not None else ctx["dag_run_id"],
                airflow_task_id if airflow_task_id is not None else ctx["airflow_task_id"],
                eff_attempt,
                source,
                dataset,
                symbol,
                window_start_utc,
                window_end_utc,
                status,
                started_at,
                finished_at,
                duration_ms,
                int(rows_received),
                int(rows_written),
                int(rows_rejected),
                watermark_before,
                watermark_after,
                error_code,
                error_reason,
                manifest_ref,
                release_id,
            ),
        ).fetchone()
        return int(row[0])

    def list_task_events(
        self,
        *,
        run_id: str | None = None,
        dag_run_id: str | None = None,
        dataset: str | None = None,
        symbol: str | None = None,
        limit: int = 500,
    ) -> list[dict[str, object]]:
        clauses, params = [], []
        for col, val in (("run_id", run_id), ("dag_run_id", dag_run_id), ("dataset", dataset), ("symbol", symbol)):
            if val is not None:
                clauses.append(f"{col}=%s")
                params.append(val)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        cols = (
            "event_id", "run_id", "dag_id", "dag_run_id", "airflow_task_id", "attempt_no",
            "source", "dataset", "symbol", "window_start_utc", "window_end_utc",
            "status", "started_at", "finished_at", "duration_ms",
            "rows_received", "rows_written", "rows_rejected",
            "watermark_before", "watermark_after", "error_code", "error_reason",
            "manifest_ref", "release_id", "recorded_at",
        )
        rows = self.connection.execute(
            f"SELECT {', '.join(cols)} FROM {self.table('ingestion_task_events')}{where} "
            f"ORDER BY event_id ASC LIMIT %s",
            (*params, int(limit)),
        ).fetchall()
        ev_ts = {"window_start_utc", "window_end_utc", "started_at", "finished_at",
                 "watermark_before", "watermark_after", "recorded_at"}
        return [
            {k: (_as_utc(v) if k in ev_ts else v) for k, v in zip(cols, r, strict=True)}
            for r in rows
        ]

    def detect_stuck_tasks(self, *, max_age_seconds: int = 600, now: datetime | None = None) -> list[dict[str, object]]:
        """Identify tasks whose latest lifecycle event is still 'running' past max_age_seconds."""
        ref = _check_utc(now, "now") if now is not None else datetime.now(UTC)
        cutoff = ref - timedelta(seconds=int(max_age_seconds))
        rows = self.connection.execute(
            f"""WITH latest AS (
                SELECT DISTINCT ON (run_id, dataset, symbol, attempt_no)
                    event_id, run_id, dag_id, dag_run_id, airflow_task_id, attempt_no,
                    source, dataset, symbol, status, COALESCE(started_at, recorded_at) AS active_since
                FROM {self.table('ingestion_task_events')}
                ORDER BY run_id, dataset, symbol, attempt_no, event_id DESC
            )
            SELECT event_id, run_id, dag_id, dag_run_id, airflow_task_id, attempt_no,
                   source, dataset, symbol, status, active_since
            FROM latest
            WHERE status = 'running' AND active_since <= %s
            ORDER BY active_since ASC""",
            (cutoff,),
        ).fetchall()
        cols = (
            "event_id", "run_id", "dag_id", "dag_run_id", "airflow_task_id", "attempt_no",
            "source", "dataset", "symbol", "status", "active_since",
        )
        return [
            {k: (_as_utc(v) if k == "active_since" else v) for k, v in zip(cols, r, strict=True)}
            for r in rows
        ]

    def link_release(self, run_id: str, release_id: str) -> int:
        """Link a published Serving release_id back to all ingestion events of run_id (G1)."""
        cur = self.connection.execute(
            f"UPDATE {self.table('ingestion_task_events')} SET release_id=%s WHERE run_id=%s",
            (release_id, run_id),
        )
        return int(cur.rowcount or 0)

    def record_replay_run(
        self,
        *,
        replay_id: str,
        source: str,
        dataset: str,
        symbols: list[str],
        window_start_utc: datetime,
        window_end_utc: datetime,
        layer: str,
        dry_run: bool,
        status: str,
        plan: dict[str, object],
        result: dict[str, object] | None = None,
        window_checksum_sha256: str | None = None,
        release_id: str | None = None,
    ) -> None:
        _check_utc(window_start_utc, "window_start_utc")
        _check_utc(window_end_utc, "window_end_utc")
        self.connection.execute(
            f"""INSERT INTO {self.table('replay_runs')} (
                replay_id, source, dataset, symbols, window_start_utc, window_end_utc,
                layer, dry_run, status, window_checksum_sha256, release_id, plan, result, finished_at
            ) VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb,
                      CASE WHEN %s IN ('completed', 'failed', 'planned') THEN now() ELSE NULL END)
            ON CONFLICT (replay_id) DO UPDATE SET
                status = EXCLUDED.status,
                window_checksum_sha256 = COALESCE(EXCLUDED.window_checksum_sha256, {self.table('replay_runs')}.window_checksum_sha256),
                release_id = COALESCE(EXCLUDED.release_id, {self.table('replay_runs')}.release_id),
                result = EXCLUDED.result,
                finished_at = EXCLUDED.finished_at""",
            (
                replay_id, source, dataset, json.dumps(symbols),
                window_start_utc, window_end_utc, layer, bool(dry_run), status,
                window_checksum_sha256, release_id,
                json.dumps(plan, default=str), json.dumps(result or {}, default=str), status,
            ),
        )

    def finish(self, run_id, report):
        self.connection.execute(f"UPDATE {self.table('pipeline_run_log')} SET status=%s,finished_at=now(),report=%s::jsonb WHERE run_id=%s",
            (report["status"], json.dumps(report, default=str), run_id))

    def release(self):
        self.connection.execute("SELECT pg_advisory_unlock(hashtextextended('crypto_quant:ingestion',0))")


def _main(argv=None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Explicit state schema migration runner (R19).")
    parser.add_argument("action", choices=["migrate", "check"])
    parser.add_argument("--state-table-prefix", default="")
    args = parser.parse_args(argv)
    with connect("owner") as conn, conn.transaction():
        store = StateStore(conn, args.state_table_prefix)
        if args.action == "check":
            conn.execute("SET TRANSACTION READ ONLY")
        applied = store.migrate() if args.action == "migrate" else []
        if not store.is_migrated():
            raise RuntimeError("Missing ingestion state migration")
        if conn.execute(
            f"""SELECT 1 FROM {store.table('ingestion_watermark')} w
                JOIN {store.table('known_gaps')} g USING (symbol, dataset)
                WHERE g.status IN ('DETECTED', 'RETRYING', 'MANUAL_REVIEW')
                  AND w.complete_watermark >= g.bar_ts LIMIT 1"""
        ).fetchone():
            raise RuntimeError("Complete watermark crosses an open gap; reconcile before deployment")
    print(json.dumps({"action": args.action, "prefix": args.state_table_prefix, "applied": applied}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
