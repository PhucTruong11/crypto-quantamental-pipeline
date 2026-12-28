-- Idempotent migration: widen Serving release scope CHECK constraints to include 'history'.
-- Safe on both freshly created databases (no-op) and existing pre-decoupling databases.

DO $$
DECLARE
    tbl text;
    con record;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'serving_releases',
        'serving_active_release',
        'serving_release_events'
    ] LOOP
        FOR con IN
            SELECT c.conname
            FROM pg_constraint c
            JOIN pg_class r ON r.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = r.relnamespace
            WHERE n.nspname = 'state'
              AND r.relname = tbl
              AND c.contype = 'c'
              AND c.conname = tbl || '_scope_check'
              AND pg_get_constraintdef(c.oid) NOT LIKE '%history%'
        LOOP
            EXECUTE format('ALTER TABLE state.%I DROP CONSTRAINT %I', tbl, con.conname);
        END LOOP;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint c
            JOIN pg_class r ON r.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = r.relnamespace
            WHERE n.nspname = 'state'
              AND r.relname = tbl
              AND c.contype = 'c'
              AND c.conname = tbl || '_scope_check'
              AND pg_get_constraintdef(c.oid) LIKE '%history%'
        ) THEN
            EXECUTE format(
                'ALTER TABLE state.%I ADD CONSTRAINT %I CHECK (scope IN (''hourly'', ''daily'', ''history'', ''ops''))',
                tbl,
                tbl || '_scope_check'
            );
        END IF;
    END LOOP;
END $$;
