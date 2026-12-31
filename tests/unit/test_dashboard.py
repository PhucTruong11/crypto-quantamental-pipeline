"""Offline regression checks for the Streamlit data boundary."""
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.data import MAX_BARS, PRICE_DAYS, QUERIES, read_preview, records, validate
from dashboard.options import normalize
from dashboard.preview import quant_queries

APP = Path(__file__).resolve().parents[2] / "infra/runtime/ui.py"


@pytest.fixture
def snapshot():
    return {
        "assets": [{"symbol": "BTC", "day": "2026-12-23", "snapshot": "2026-12-12"}],
        "bars": [{"symbol": "BTC", "day": "2026-12-23"}],
        "defi": [{"symbol": "BTC", "day": "2026-12-24", "tvl": None, "fees": 0}],
        "sectors": [{"sector": "Layer1", "day": "2026-12-23"}],
        "matrix": [], "baseline": [], "exceptions": [], "snapshot_days": [],
        "quality": [{"last_day": "2026-12-23"}],
    }


def test_hourly_prices_bound_warmup_exclude_open_and_validate_keys(snapshot):
    with duckdb.connect() as db:
        db.execute("create schema main_gold")
        db.execute("""
            create table main_gold.fact_price_1h as
            select 'BTC' as symbol, ts as bar_ts, ts + interval '1 hour' as close_time,
                   10 as open, 12 as high, 9 as low, 11 as close, 0 as quote_asset_volume
            from generate_series(date_trunc('hour', now()) - interval '60 hours',
                                 date_trunc('hour', now()), interval '1 hour') as hours(ts)
        """)
        rows = db.sql(quant_queries(db)["hourly_bars"]).fetchall()
        assert len(rows) == 53
        assert rows[-1][1] == db.execute("select max(bar_ts) - interval '1 hour' from main_gold.fact_price_1h").fetchone()[0]
        assert rows[-1][-1] == 0
    bar = {"symbol": "BTC", "bar_ts": rows[-1][1].isoformat()}
    assert validate({**snapshot, "hourly_bars": [bar]})
    with pytest.raises(ValueError, match="duplicate key"):
        validate({**snapshot, "hourly_bars": [bar, bar]})


def test_preview_separates_newer_defi_from_scoring(tmp_path, snapshot):
    for key in QUERIES:
        pq.write_table(pa.Table.from_pylist(snapshot[key]), tmp_path / f"{key}.parquet")
    data = read_preview(tmp_path)
    assert validate(data)
    assert data["defi"][0]["tvl"] is None and data["defi"][0]["fees"] == 0
    assert records([{"day": date(2026, 12, 23), "price": Decimal("0.00000123")}]) == [
        {"day": "2026-12-23", "price": 0.00000123}
    ]


def test_bounded_long_price_history(snapshot):
    with duckdb.connect(":memory:") as db:
        db.execute("create schema serving")
        db.execute(f"""create table serving.fact_price_daily as
            select 'BTC' as symbol, date '2026-12-23' - i::int as bar_date,
                   1 as open, 1 as high, 1 as low, 1 as close, 0 as quote_asset_volume,
                   0 as pct_return_1d, 0 as taker_buy_ratio, null as okx_close
            from range({PRICE_DAYS + 1}) r(i)""")
        bars = db.sql(QUERIES["bars"]).fetchall()
        assert len(bars) == PRICE_DAYS > 386
        assert bars[-1][1] == date(2026, 12, 23)
    snapshot["bars"] *= MAX_BARS + 1
    with pytest.raises(ValueError, match="dashboard limit"):
        validate(snapshot)


def test_quant_preview_utc_window_and_coverage(tmp_path, snapshot):
    with duckdb.connect(":memory:") as db:
        db.execute("set timezone='UTC'")
        db.execute("create schema main_gold")
        db.execute("create table main_gold.fact_price_daily as select date '2026-12-23' as bar_date")
        db.execute("""create table main_gold.feature_orderflow_1h as
            select 'BTC' as symbol, date '2026-12-23' + d::int + i * interval '1 hour' as bar_ts,
                   d=-1 and i=2 as is_missing, case when d<>-2 or i<>0 then 0 end as net_taker_flow_usd,
                   2 as quote_asset_volume, 3 as number_of_trades
            from (values (-90),(-89),(-2),(-1),(0),(1)) days(d) cross join range(24) h(i)""")
        assert "defi_history" not in quant_queries(db)
        db.execute("""create table main_gold.fact_defillama_history as
            select 'BTC' as symbol, date '2026-12-23' + d::int as metric_date,
                   0 as tvl_usd, 1 as fees_usd, null as revenue_usd, 30 as fees_30d_usd,
                   null as revenue_30d_usd, 'ok' as tvl_status, 'ok' as fees_status, 'missing' as revenue_status
            from (values (-90),(-89),(0),(1)) days(d)""")
        for key, sql in quant_queries(db).items():
            pq.write_table(db.sql(sql).to_arrow_table(), tmp_path / f"{key}.parquet")
        db.execute("insert into main_gold.feature_orderflow_1h select * from main_gold.feature_orderflow_1h")
        with pytest.raises(duckdb.Error, match="Duplicate hourly"):
            db.sql(quant_queries(db)["hourly_days"]).fetchall()
    for key in QUERIES:
        pq.write_table(pa.Table.from_pylist(snapshot[key]), tmp_path / f"{key}.parquet")
    data = read_preview(tmp_path)
    assert validate(data)
    profiles = [r["net_by_hour"] for r in data["hourly_days"]]
    assert profiles[0] == [0] * 24
    assert profiles[1][0] is None and profiles[2][2] is None
    assert [(r["hours"], r["net"], r["volume"], r["trades"]) for r in data["hourly_days"]] == [
        (24, 0, 48, 72), (24, None, 48, 72), (23, None, None, None), (24, 0, 48, 72)]
    assert [r["day"] for r in data["defi_history"]] == ["2026-09-25", "2026-12-23"]
    assert data["defi_history"][0]["tvl"] == 0 and data["defi_history"][0]["revenue"] is None
    data["defi_history"] *= 2
    with pytest.raises(ValueError, match="duplicate"):
        validate(data)


def test_option_chain(snapshot):
    row = dict(instrument_name="BTC-15JAN27-48000-C", creation_timestamp=1798102800000,
               open_interest=0, mark_iv=58.59, underlying_price=48141)
    put = dict(row, instrument_name="BTC-15JAN27-48000-P", open_interest=None)
    chain = records(normalize("BTC", [row, put]))
    assert chain[0]["expiry"] == "2027-01-15" and chain[0]["iv"] == 58.59
    assert chain[0]["oi"] == 0 and chain[1]["oi"] is None
    snapshot["options"] = chain
    assert validate(snapshot)
    for invalid in [row, dict(put, instrument_name="ETH-15JAN27-48000-P"),
                    dict(put, mark_iv=float("nan")), dict(put, open_interest=-1),
                    dict(put, creation_timestamp=row["creation_timestamp"] + 61000)]:
        with pytest.raises(ValueError):
            normalize("BTC", [row, invalid])


@pytest.mark.parametrize("field", ["assets", "bars", "baseline", "defi", "flow", "options"])
def test_duplicate_keys_fail_closed(field, snapshot):
    snapshot["flow"] = [{"symbol": "BTC", "bar_ts": "2026-12-23T04:00:00+00:00"}]
    snapshot["options"] = [dict(currency="ETH", expiry="2027-01-15", strike=2000, side="C")]
    if field == "baseline":
        snapshot[field] = [{"symbol": "BTC"}]
    snapshot[field] *= 2
    with pytest.raises(ValueError, match="duplicate"):
        validate(snapshot)


def test_guard_dates(snapshot):
    assert not validate({})
    snapshot["assets"][0]["snapshot"] = "2026-12-24"
    with pytest.raises(ValueError, match="Future"):
        validate(snapshot)
    snapshot["sectors"][0]["day"] = "2026-12-22"
    with pytest.raises(ValueError, match="Mixed"):
        validate(snapshot)


def test_streamlit_reader_and_empty_release(snapshot, monkeypatch):
    import streamlit as st

    monkeypatch.setattr("sys.argv", [str(APP)])
    with patch("db.connect") as connect, patch("dashboard.data.read_serving") as read:
        st.cache_data.clear()
        read.return_value = {}
        ui = AppTest.from_file(str(APP)).run(timeout=10)
        assert not ui.exception and "Chưa có" in ui.info[0].value
        connect.assert_called_once_with("reader")
        st.cache_data.clear()
        read.return_value = snapshot
        ui.run(timeout=10)
        assert not ui.exception and len(ui.get("bidi_component")) == 1
        st.cache_data.clear()
        read.side_effect = RuntimeError("private connection details")
        ui.run(timeout=10)
        assert not ui.exception and "private" not in ui.error[0].value
        st.cache_data.clear()
