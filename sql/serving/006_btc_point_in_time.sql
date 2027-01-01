-- Independent of WAP pruning. A revision is usable only after its activation was observed.
CREATE TABLE IF NOT EXISTS state.btc_hourly_revisions (
    revision_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    release_id text NOT NULL,
    bar_ts timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    available_at timestamptz,
    open numeric(38,18) NOT NULL,
    close numeric(38,18) NOT NULL,
    quote_volume numeric(38,18) NOT NULL,
    taker_buy_quote numeric(38,18)
);
CREATE INDEX IF NOT EXISTS btc_revision_key ON state.btc_hourly_revisions(bar_ts,revision_id DESC);
CREATE OR REPLACE VIEW serving.research_point_in_time AS
SELECT 'binance'::text AS venue, 'BTC'::text AS symbol, '1h'::text AS interval,
       revision_id, release_id, bar_ts, received_at, available_at,
       min(available_at) OVER (PARTITION BY bar_ts) AS first_seen_at,
       open, close, quote_volume, taker_buy_quote
FROM state.btc_hourly_revisions
WHERE available_at IS NOT NULL;
REVOKE ALL ON serving.research_point_in_time FROM PUBLIC;
GRANT SELECT ON serving.research_point_in_time TO crypto_quant_reader;
