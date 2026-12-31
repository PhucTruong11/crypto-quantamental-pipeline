{{ config(enabled=var('deribit_file', '') != '') }}

-- Reject dropped contracts during the key/value reconciliation before publish.
select currency, expiry, strike, side, as_of, oi, iv, underlying
from {{ ref('stg_deribit_options') }}
where currency in ('BTC', 'ETH') and side in ('C', 'P')
  and strike > 0 and isfinite(strike)
  and (oi is null or (isfinite(oi) and oi >= 0))
  and (iv is null or (isfinite(iv) and iv >= 0))
  and (underlying is null or (isfinite(underlying) and underlying > 0))
  and expiry + time '08:00:00' > timezone('UTC', as_of)
