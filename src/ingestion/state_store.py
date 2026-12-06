"""Project-identity guarded state; no owner/admin fallback on denied access."""
import json
import uuid
from datetime import UTC, timedelta

from src.common.config import ROOT, identifier
from src.common.lake_writer import atomic_write
from src.ingestion.universe import build_snapshot, membership_changes

try:
    from infra.runtime.db import connect
except ModuleNotFoundError as exc:
    if exc.name not in {"infra", "infra.runtime"}:
        raise
    from db import connect  # Runtime image exposes the same canonical guard at /app/db.py.

__all__ = ["StateStore", "connect"]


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

    def finish(self, run_id, report):
        self.connection.execute(f"UPDATE {self.table('pipeline_run_log')} SET status=%s,finished_at=now(),report=%s::jsonb WHERE run_id=%s",
            (report["status"], json.dumps(report, default=str), run_id))

    def release(self):
        self.connection.execute("SELECT pg_advisory_unlock(hashtextextended('crypto_quant:ingestion',0))")
