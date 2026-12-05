CREATE TABLE IF NOT EXISTS state.{prefix}ingestion_scope (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), lake_id text NOT NULL
);
CREATE TABLE IF NOT EXISTS state.{prefix}ingestion_watermark (
    symbol text NOT NULL, dataset text NOT NULL, last_bar_ts timestamptz NOT NULL,
    last_success_at timestamptz NOT NULL DEFAULT now(), status text NOT NULL,
    PRIMARY KEY (symbol, dataset)
);
CREATE TABLE IF NOT EXISTS state.{prefix}ingestion_task_state (
    run_id text NOT NULL, symbol text NOT NULL, dataset text NOT NULL,
    status text NOT NULL, rows_written bigint NOT NULL, detail jsonb NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (run_id, symbol, dataset)
);
CREATE TABLE IF NOT EXISTS state.{prefix}pipeline_run_log (
    run_id text PRIMARY KEY, status text NOT NULL, started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz, report jsonb NOT NULL DEFAULT '{}'::jsonb
);
