CREATE TABLE IF NOT EXISTS state.{prefix}universe_version (
    version text PRIMARY KEY,
    snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot->'assets') = 'array'),
    created_at timestamptz NOT NULL DEFAULT now(),
    CHECK (snapshot->>'version' = version)
);
CREATE TABLE IF NOT EXISTS state.{prefix}universe_selection (
    selection_seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    universe_version text NOT NULL REFERENCES state.{prefix}universe_version(version),
    run_id text NOT NULL UNIQUE REFERENCES state.{prefix}pipeline_run_log(run_id),
    observed_at timestamptz NOT NULL DEFAULT now(),
    changes jsonb NOT NULL
);
CREATE OR REPLACE VIEW state.{prefix}universe_membership AS
WITH periods AS (
    SELECT selection_seq, universe_version, run_id,
           observed_at AS effective_from,
           lead(observed_at) OVER (ORDER BY selection_seq) AS effective_to
    FROM state.{prefix}universe_selection
)
SELECT p.selection_seq, p.universe_version, p.run_id,
       p.effective_from, p.effective_to,
       member->>'symbol' AS symbol, member AS asset
FROM periods p
JOIN state.{prefix}universe_version v ON v.version = p.universe_version
CROSS JOIN LATERAL jsonb_array_elements(v.snapshot->'assets') AS member;
