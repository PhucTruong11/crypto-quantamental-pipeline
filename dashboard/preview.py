"""Make an isolated preview from local Gold. Never publish or change the source catalog."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from dashboard.data import OPTIONAL, QUERIES, read_preview, validate
from dashboard.options import fetch_options

LOCAL = Path(__file__).resolve().parents[1] / ".local"


def quant_queries(db):
    # Gold dates are UTC. The hourly feed can already include part of the following day.
    queries = {"hourly_days": """
        with daily as (
            select symbol, bar_ts::date as day,
                   case when count(*) <> count(distinct bar_ts) then error('Duplicate hourly key')
                        when bool_or(bar_ts <> date_trunc('hour',bar_ts)) then error('Invalid hourly time')
                        else count(*) filter (where not is_missing)
                   end as hours,
                   sum(net_taker_flow_usd) as net, sum(quote_asset_volume) as volume, sum(number_of_trades) as trades,
                   count(net_taker_flow_usd) as n_net, count(quote_asset_volume) as n_volume,
                   count(number_of_trades) as n_trades,
                   list(hour(bar_ts) order by bar_ts) as slots,
                   list(case when not is_missing then net_taker_flow_usd::double end order by bar_ts) as flows
            from main_gold.feature_orderflow_1h
            cross join (select max(bar_date) as last_day from main_gold.fact_price_daily)
            where bar_ts::date between last_day - 89 and last_day
            group by symbol, bar_ts::date
        )
        select symbol, day, hours,
               list_transform(range(24), lambda h: flows[list_position(slots, h)]) as net_by_hour,
               case when hours=24 and n_net=24 then net end as net,
               case when hours=24 and n_volume=24 then volume end as volume,
               case when hours=24 and n_trades=24 then trades end as trades
        from daily order by symbol, day limit 9001"""}
    if db.sql("""select 1 from information_schema.tables where table_schema='main_gold'
                 and table_name='fact_defillama_history'""").fetchall():
        queries["defi_history"] = """
            select symbol, metric_date as day, tvl_usd as tvl, fees_usd as fees, revenue_usd as revenue,
                   fees_30d_usd as fees_30d, revenue_30d_usd as revenue_30d,
                   tvl_status, fees_status, revenue_status
            from main_gold.fact_defillama_history
            cross join (select max(bar_date) as last_day from main_gold.fact_price_daily)
            where metric_date between last_day - 89 and last_day
            order by symbol, day limit 9001"""
    if db.sql("""select 1 from information_schema.tables where table_schema='main_gold'
                 and table_name='fact_price_1h'""").fetchall():
        queries["hourly_bars"] = OPTIONAL["hourly_bars"].replace("serving.", "main_gold.")
    return queries


def export_preview(*, options=False):
    destination = LOCAL / "dashboard-preview"
    with TemporaryDirectory(dir=LOCAL) as work:
        folder = Path(work) / "draft"
        folder.mkdir()
        with duckdb.connect(str(LOCAL / "duckdb/crypto_quant_gold.duckdb"), read_only=True,
                            config={"threads": 1}) as db:
            db.execute("SET TimeZone='UTC'")
            for key, sql in {**QUERIES, "flow": OPTIONAL["flow"], **quant_queries(db)}.items():
                table = db.sql(sql.replace("serving.", "main_gold.")).to_arrow_table()
                pq.write_table(table, folder / f"{key}.parquet")
        if options:
            pq.write_table(pa.Table.from_pylist(fetch_options()), folder / "options.parquet")
        data = read_preview(folder)
        if not validate(data):
            raise ValueError("Empty Gold")
        # A new immutable folder avoids mixed generations during refresh.
        release = f"{data['quality'][0]['last_day']}-{Path(work).name}"
        destination.mkdir(exist_ok=True)
        folder.rename(destination / release)
        pointer = Path(work) / "current"
        pointer.write_text(release, encoding="utf-8")
        pointer.replace(destination / "current")
        print(release, len(data["assets"]), "assets,", len(data["bars"]), "daily bars")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--options", action="store_true", help="Include public Deribit BTC and ETH snapshots")
    export_preview(options=parser.parse_args().options)
