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

__all__ = ["StateStore", "airflow_context", "connect", "summarize_attempt_rows"]

VALID_EVENT_STATUSES = frozenset({"queued", "running", "success", "failed", "skipped", "partial"})
TERMINAL_EVENT_STATUSES = frozenset({"success", "failed", "skipped", "partial"})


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

    def acquire(self, lake_root):
        locked = self.connection.execute("SELECT pg_try_advisory_lock(hashtextextended('crypto_quant:ingestion',0))").fetchone()[0]
        if not locked:
            raise RuntimeError("Another Crypto ingestion writer owns the database lock")
        identity_file = lake_root / ".lake-id"
        if not identity_file.exists():
            atomic_write(identity_file, uuid.uuid4().hex.encode())
        lake_id = uuid.UUID(identity_file.read_text().strip()).hex
        with self.connection.transaction():
            for path in sorted((ROOT / "sql/state").glob("*.sql")):
                self.connection.execute(path.read_text().replace("{prefix}", self.prefix))
            self.connection.execute(f"INSERT INTO {self.table('ingestion_scope')} (lake_id) VALUES (%s) ON CONFLICT DO NOTHING", (lake_id,))
            bound = self.connection.execute(f"SELECT lake_id FROM {self.table('ingestion_scope')}").fetchone()[0]
            if bound != lake_id:
                raise ValueError("State prefix is bound to another lake; use a separate prefix")

    def get_watermark(self, symbol, dataset):
        row = self.connection.execute(f"SELECT last_bar_ts FROM {self.table('ingestion_watermark')} WHERE symbol=%s AND dataset=%s", (symbol, dataset)).fetchone()
        return row[0] if row else None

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

    def record(self, run_id, symbol, dataset, status, rows, detail, watermark=None):
        if watermark is not None and watermark.utcoffset() != timedelta(0):
            raise ValueError("Watermark must be UTC")
        with self.connection.transaction():
            if status == "stale":
                self.connection.execute(f"UPDATE {self.table('ingestion_watermark')} SET status='stale' WHERE symbol=%s AND dataset=%s", (symbol, dataset))
            if watermark is not None and status == "ok":
                self.connection.execute(f"""INSERT INTO {self.table('ingestion_watermark')} AS previous
                    (symbol,dataset,last_bar_ts,status) VALUES (%s,%s,%s,'active')
                    ON CONFLICT(symbol,dataset) DO UPDATE SET last_bar_ts=GREATEST(previous.last_bar_ts,EXCLUDED.last_bar_ts),
                    last_success_at=now(),status='active'""", (symbol, dataset, watermark))
            self.connection.execute(f"""INSERT INTO {self.table('ingestion_task_state')}
                (run_id,symbol,dataset,status,rows_written,detail) VALUES (%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT(run_id,symbol,dataset) DO UPDATE SET status=EXCLUDED.status,
                rows_written=EXCLUDED.rows_written,detail=EXCLUDED.detail,finished_at=now()""",
                (run_id, symbol, dataset, status, rows, json.dumps(detail, default=str)))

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
        return [dict(zip(cols, r, strict=True)) for r in rows]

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
        return [dict(zip(cols, r, strict=True)) for r in rows]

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
