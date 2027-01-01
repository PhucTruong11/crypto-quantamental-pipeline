-- v0.0.5 (R14/R26): Expose sanitized publish_health, coverage_summary, and ingestion/gap aggregates
-- via dedicated additive read-only views serving.release_health and serving.ingestion_health.
-- Preserves serving.serving_releases untouched so 001..007 remain idempotent on re-run.

ALTER TABLE state.serving_releases
    ADD COLUMN IF NOT EXISTS publish_health text NOT NULL DEFAULT 'HEALTHY'
        CHECK (publish_health IN ('HEALTHY', 'DEGRADED', 'FAILED'));

ALTER TABLE state.serving_releases
    ADD COLUMN IF NOT EXISTS coverage_summary jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE OR REPLACE VIEW serving.release_health AS
SELECT
    r.scope,
    r.release_id,
    (a.release_id IS NOT NULL) AS is_current,
    r.status,
    r.publish_health,
    r.coverage_summary,
    r.published_at
FROM state.serving_releases r
LEFT JOIN state.serving_active_release a
    ON a.scope = r.scope AND a.release_id = r.release_id;

GRANT SELECT ON serving.release_health TO crypto_quant_reader;

-- Sanitized singleton summary of latest ingestion coverage and Gap Registry ages (R26).
CREATE TABLE IF NOT EXISTS state.serving_ingestion_health (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    latest_run_id text,
    latest_health_state text,
    latest_coverage_pct double precision,
    healthy_tasks integer,
    configured_tasks integer,
    open_gaps_total integer NOT NULL DEFAULT 0,
    open_gaps_over_3h integer NOT NULL DEFAULT 0,
    open_gaps_over_6h integer NOT NULL DEFAULT 0,
    open_gaps_over_24h integer NOT NULL DEFAULT 0,
    manual_review_gaps integer NOT NULL DEFAULT 0,
    resolved_gaps_24h integer NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW serving.ingestion_health AS
SELECT
    latest_run_id,
    latest_health_state,
    latest_coverage_pct,
    healthy_tasks,
    configured_tasks,
    open_gaps_total,
    open_gaps_over_3h,
    open_gaps_over_6h,
    open_gaps_over_24h,
    manual_review_gaps,
    resolved_gaps_24h,
    updated_at
FROM state.serving_ingestion_health;

GRANT SELECT ON serving.ingestion_health TO crypto_quant_reader;
