-- PostgreSQL Serving P5-D Transactional Outbox, Claim-Check Leases, and Ordered Consumer State.
-- All tables remain private to schema state (crypto_quant_owner RW; hidden from crypto_quant_reader).
-- Outbox rows intentionally carry NO ON DELETE CASCADE to state.serving_releases so release pruning
-- can never silently drop un-relayed or historical release notifications.

CREATE TABLE IF NOT EXISTS state.serving_scope_seq (
    scope text PRIMARY KEY CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    last_seq bigint NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS state.serving_outbox (
    event_id text PRIMARY KEY,
    tx_id text NOT NULL,
    batch_scopes text[] NOT NULL CHECK (cardinality(batch_scopes) >= 1),
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    scope_seq bigint NOT NULL CHECK (scope_seq > 0),
    action text NOT NULL CHECK (action IN ('PUBLISH', 'ROLLBACK')),
    from_release_id text,
    to_release_id text NOT NULL,
    as_of_utc timestamptz NOT NULL,
    source_hourly_release_id text,
    checksum_sha256 text NOT NULL,
    row_counts jsonb NOT NULL DEFAULT '{}'::jsonb,
    claim_check jsonb,
    payload jsonb NOT NULL,
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'ACKED')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    acked_at timestamptz,
    kafka_topic text,
    kafka_partition integer,
    kafka_offset bigint,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (scope, scope_seq)
);

CREATE INDEX IF NOT EXISTS idx_serving_outbox_pending_head
    ON state.serving_outbox (scope, scope_seq ASC)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_serving_outbox_to_release
    ON state.serving_outbox (scope, to_release_id, scope_seq DESC);

CREATE TABLE IF NOT EXISTS state.serving_release_leases (
    consumer_group text NOT NULL,
    release_id text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    leased_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (consumer_group, release_id)
);

CREATE INDEX IF NOT EXISTS idx_serving_release_leases_active
    ON state.serving_release_leases (scope, expires_at DESC);

CREATE TABLE IF NOT EXISTS state.serving_consumer_state (
    consumer_group text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    last_applied_seq bigint NOT NULL DEFAULT 0 CHECK (last_applied_seq >= 0),
    blocked_seq bigint CHECK (blocked_seq IS NULL OR blocked_seq > 0),
    blocked_event_id text,
    active_release_id text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, scope)
);

CREATE TABLE IF NOT EXISTS state.serving_consumer_events (
    consumer_group text NOT NULL,
    event_id text NOT NULL,
    tx_id text NOT NULL,
    batch_scopes text[] NOT NULL,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    scope_seq bigint NOT NULL CHECK (scope_seq > 0),
    action text NOT NULL CHECK (action IN ('PUBLISH', 'ROLLBACK')),
    release_id text NOT NULL,
    from_release_id text,
    status text NOT NULL CHECK (status IN ('APPLIED', 'INVALIDATED', 'SKIPPED')),
    result jsonb NOT NULL DEFAULT '{}'::jsonb,
    processed_at timestamptz NOT NULL DEFAULT now(),
    invalidated_at timestamptz,
    invalidation_reason text,
    PRIMARY KEY (consumer_group, event_id),
    UNIQUE (consumer_group, scope, scope_seq)
);

CREATE INDEX IF NOT EXISTS idx_serving_consumer_events_tx
    ON state.serving_consumer_events (consumer_group, tx_id);

CREATE INDEX IF NOT EXISTS idx_serving_consumer_events_release
    ON state.serving_consumer_events (consumer_group, scope, release_id)
    WHERE status = 'APPLIED';

CREATE TABLE IF NOT EXISTS state.serving_consumer_dlq (
    consumer_group text NOT NULL,
    event_id text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('hourly', 'daily', 'history', 'ops')),
    scope_seq bigint NOT NULL CHECK (scope_seq > 0),
    payload jsonb NOT NULL,
    error_class text NOT NULL,
    error_message text NOT NULL,
    dlq_offset bigint,
    status text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'REPLAYED', 'SKIPPED')),
    resolution_reason text,
    created_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX IF NOT EXISTS idx_serving_consumer_dlq_open
    ON state.serving_consumer_dlq (consumer_group, scope, scope_seq ASC)
    WHERE status = 'OPEN';
