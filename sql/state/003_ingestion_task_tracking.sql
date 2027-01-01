-- G1-G2 append-only ingestion task tracking and G3-G4 selective replay audit log.
-- Strictly additive: preserves existing ingestion_task_state and ingestion_watermark tables.

CREATE TABLE IF NOT EXISTS state.{prefix}ingestion_task_events (
    event_id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    dag_id text,
    dag_run_id text,
    airflow_task_id text,
    attempt_no integer NOT NULL DEFAULT 1 CHECK (attempt_no >= 1),
    source text NOT NULL,
    dataset text NOT NULL,
    symbol text NOT NULL,
    window_start_utc timestamptz,
    window_end_utc timestamptz,
    status text NOT NULL CHECK (status IN ('queued', 'running', 'success', 'failed', 'skipped', 'partial')),
    started_at timestamptz,
    finished_at timestamptz,
    duration_ms integer CHECK (duration_ms IS NULL OR duration_ms >= 0),
    rows_received integer NOT NULL DEFAULT 0 CHECK (rows_received >= 0),
    rows_written integer NOT NULL DEFAULT 0 CHECK (rows_written >= 0),
    rows_rejected integer NOT NULL DEFAULT 0 CHECK (rows_rejected >= 0),
    watermark_before timestamptz,
    watermark_after timestamptz,
    error_code text,
    error_reason text,
    manifest_ref text,
    release_id text,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_{prefix}ingestion_task_events_run
    ON state.{prefix}ingestion_task_events (run_id, dataset, symbol, attempt_no);

CREATE INDEX IF NOT EXISTS idx_{prefix}ingestion_task_events_lookup
    ON state.{prefix}ingestion_task_events (dataset, symbol, recorded_at DESC);

CREATE TABLE IF NOT EXISTS state.{prefix}replay_runs (
    replay_id text PRIMARY KEY,
    source text NOT NULL,
    dataset text NOT NULL,
    symbols jsonb NOT NULL,
    window_start_utc timestamptz NOT NULL,
    window_end_utc timestamptz NOT NULL,
    layer text NOT NULL CHECK (layer IN ('raw-to-bronze', 'bronze-to-gold', 'all')),
    dry_run boolean NOT NULL DEFAULT false,
    status text NOT NULL CHECK (status IN ('planned', 'running', 'completed', 'failed')),
    window_checksum_sha256 text,
    release_id text,
    plan jsonb NOT NULL DEFAULT '{}'::jsonb,
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);
