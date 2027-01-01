from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pyarrow as pa
import pytest

from scripts.btc_readiness import summarize
from src.ops.quality_governance import as_of_point_in_time


def test_independent_labels_and_weighted_flow():
    start = datetime(2024, 1, 1, tzinfo=UTC)
    rows = [dict(bar_ts=start + timedelta(hours=i), close=Decimal(100), open=Decimal(100),
                 quote_asset_volume=100, taker_buy_quote_vol=80, _ingested_at=start + timedelta(days=5))
            for i in range(72)]
    for row in rows[13:25]:
        row.update(quote_asset_volume=900, taker_buy_quote_vol=360)
    rows[50]["open"] = Decimal(102)
    days = [dict(decision_at_utc=start + timedelta(days=i, minutes=75), ret_1h=0, ret_4h=0,
                 ret_24h=0, volatility_24h=0, flow_count=24, quote_volume_24h=12000,
                 taker_buy_share_24h=0.44, target_return_24h=0.02) for i in range(3)]
    report = summarize(pa.Table.from_pylist(days), rows)
    assert report["historical_pairs"] == 1
    assert not report["retrospective_ready"] and report["verified_at_decision"] == 0
    days[1]["taker_buy_share_24h"] = 0.60
    with pytest.raises(ValueError, match="taker_buy_share"):
        summarize(pa.Table.from_pylist(days), rows)


def test_revision_requires_publication_and_closed_bar():
    t = datetime(2024, 1, 1, 1, 15, tzinfo=UTC)
    bar = dict(symbol="BTC", bar_ts=t.replace(hour=0, minute=0), close=100,
               _ingested_at=t - timedelta(minutes=10), available_at=t)
    future = dict(bar, close=102, available_at=t + timedelta(minutes=1))
    unclosed = dict(bar, bar_ts=t.replace(minute=0), close_time=t + timedelta(minutes=45))
    assert as_of_point_in_time([future, bar, unclosed], as_of_utc=t) == [bar]
    with pytest.raises(ValueError, match="Conflicting"):
        as_of_point_in_time([bar, dict(bar, close=99)], as_of_utc=t)
