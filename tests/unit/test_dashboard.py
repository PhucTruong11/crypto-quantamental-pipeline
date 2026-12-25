"""Offline regression checks for the Streamlit data boundary."""
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.data import QUERIES, read_preview, records, validate
from dashboard.options import normalize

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


def test_preview_separates_newer_defi_from_scoring(tmp_path, snapshot):
    for key in QUERIES:
        pq.write_table(pa.Table.from_pylist(snapshot[key]), tmp_path / f"{key}.parquet")
    data = read_preview(tmp_path)
    assert validate(data)
    assert data["defi"][0]["tvl"] is None and data["defi"][0]["fees"] == 0
    assert records([{"day": date(2026, 12, 23), "price": Decimal("0.00000123")}]) == [
        {"day": "2026-12-23", "price": 0.00000123}
    ]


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
