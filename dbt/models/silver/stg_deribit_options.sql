{{ config(enabled=var('deribit_file', '') != '') }}

select currency, expiry::date as expiry, strike::double as strike, side,
       as_of::timestamptz as as_of, oi::double as oi, iv::double as iv,
       underlying::double as underlying
from read_parquet('{{ var("deribit_file", "") | replace("'", "''") }}')
