-- v0.0.5 (R12): Dual watermarks (observed vs complete) and Gap Registry (known_gaps).
-- Strictly additive: preserves existing ingestion_watermark rows and contracts.

ALTER TABLE state.{prefix}ingestion_watermark
    ADD COLUMN IF NOT EXISTS observed_watermark timestamptz;

ALTER TABLE state.{prefix}ingestion_watermark
    ADD COLUMN IF NOT EXISTS complete_watermark timestamptz;

UPDATE state.{prefix}ingestion_watermark
SET observed_watermark = COALESCE(observed_watermark, last_bar_ts),
    complete_watermark = COALESCE(complete_watermark, last_bar_ts)
-- A populated observed watermark with NULL complete is a legitimate leading gap.
WHERE observed_watermark IS NULL;

CREATE TABLE IF NOT EXISTS state.{prefix}known_gaps (
    symbol text NOT NULL,
    venue text NOT NULL,
    interval text NOT NULL,
    dataset text NOT NULL,
    bar_ts timestamptz NOT NULL,
    first_detected_at timestamptz NOT NULL DEFAULT now(),
    last_checked_at timestamptz NOT NULL DEFAULT now(),
    retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_at timestamptz,
    reason text NOT NULL DEFAULT '',
    status text NOT NULL DEFAULT 'DETECTED'
        CHECK (status IN ('DETECTED', 'RETRYING', 'RESOLVED', 'CONFIRMED_UNAVAILABLE', 'MANUAL_REVIEW')),
    resolved_at timestamptz,
    detail jsonb NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (symbol, venue, interval, bar_ts)
);

CREATE INDEX IF NOT EXISTS idx_{prefix}known_gaps_open
    ON state.{prefix}known_gaps (status, next_retry_at, dataset, symbol);

CREATE INDEX IF NOT EXISTS idx_{prefix}known_gaps_symbol_dataset
    ON state.{prefix}known_gaps (symbol, dataset, status, bar_ts);
