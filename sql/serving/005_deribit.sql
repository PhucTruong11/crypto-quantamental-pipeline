-- Independent of the four WAP scopes. History belongs to the immutable hourly lake.
CREATE TABLE IF NOT EXISTS state.deribit_current (
    snapshot_hour timestamptz NOT NULL,
    currency text NOT NULL CHECK (currency IN ('BTC', 'ETH')),
    expiry date NOT NULL,
    strike double precision NOT NULL CHECK (strike > 0),
    side text NOT NULL CHECK (side IN ('C', 'P')),
    as_of timestamptz NOT NULL,
    oi double precision CHECK (oi >= 0),
    iv double precision CHECK (iv >= 0),
    underlying double precision CHECK (underlying > 0),
    PRIMARY KEY (currency, expiry, strike, side)
);
CREATE OR REPLACE VIEW serving.option_chain AS
SELECT currency, expiry, strike, side, as_of, oi, iv, underlying, snapshot_hour
FROM state.deribit_current;
CREATE OR REPLACE VIEW serving.deribit_snapshot AS
SELECT max(snapshot_hour) AS slot FROM state.deribit_current;
REVOKE ALL ON serving.option_chain, serving.deribit_snapshot FROM PUBLIC;
GRANT SELECT ON serving.option_chain, serving.deribit_snapshot TO crypto_quant_reader;
