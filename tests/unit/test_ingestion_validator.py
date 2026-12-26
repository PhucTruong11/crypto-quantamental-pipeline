from decimal import Decimal, getcontext

import pytest
from pydantic import ValidationError

from src.ingestion.validator import fundamental_row, validate_candles

getcontext().prec = 76


def test_okx_precision_closed_and_quarantine():
    meta = {"received_at": "2026-12-05T01:00:00+00:00", "run_id": "t", "body_sha256": "sha", "business_raw_file": "x"}
    asset = {"symbol": "PEPE"}
    raw = ["1796342400000", *(["0.0000043171"] * 4), "2", "5232476.44814709889", "5232476.44814709889", "1"]
    start = int(raw[0])
    rows, bad, profile = validate_candles(asset, "okx", "1d", [(raw, meta)], start, start + 86400000)
    assert not bad and len(rows) == 1
    assert rows[0]["close"] == Decimal("0.0000043171")
    assert rows[0]["quote_asset_volume"] == Decimal("5232476.44814709889")
    assert rows[0]["number_of_trades"] is None
    broken = raw.copy()
    broken[2] = "0.00000001"
    rows, bad, profile = validate_candles(asset, "okx", "1d", [(broken, meta)], start, start + 86400000)
    assert not rows and bad and profile["publication_status"] == "error"
    raw[8] = "0"
    rows, bad, profile = validate_candles(asset, "okx", "1d", [(raw, meta)], start, start + 86400000)
    assert not rows and not bad and profile["dropped_unclosed"] == 1


def test_precision_excess_is_rejected_without_rounding():
    meta = {"received_at": "2026-12-05T01:00:00+00:00", "run_id": "t", "body_sha256": "sha", "business_raw_file": "x"}
    raw = ["0", *(["0.0000000000000000001"] * 4), "1", "1", "1", "1"]
    rows, bad, _ = validate_candles({"symbol": "X"}, "okx", "1d", [(raw, meta)], 0, 86400000)
    assert not rows and bad


def test_http_success_with_old_data_is_stale_and_never_published():
    meta = {"received_at": "2026-12-05T01:00:00+00:00", "run_id": "t", "body_sha256": "sha", "business_raw_file": "x"}
    raw = ["0", *(["1"] * 4), "1", "1", "1", "1"]
    rows, bad, profile = validate_candles({"symbol": "OLD"}, "okx", "1d", [(raw, meta)], 86400000, 3 * 86400000)
    assert not rows and not bad
    assert profile["publication_status"] == "stale"


@pytest.mark.parametrize("prices", [(100, 105), (105, 100), (100, 105, 100), (100, 100, 105)])
def test_conflicting_key_quarantines_all_versions_and_keeps_its_neighbor(prices):
    meta = {"received_at": "2026-12-05T01:00:00+00:00", "run_id": "t", "body_sha256": "sha"}
    records = [(["0", "100", "105", "99", str(p), "1", "1", "1", "1"], meta | {"business_raw_file": str(i)})
               for i, p in enumerate(prices)]
    good = (["86400000", "100", "105", "99", "104", "1", "1", "1", "1"], meta | {"business_raw_file": "good"})
    rows, bad, profile = validate_candles({"symbol": "X"}, "okx", "1d", records + [good, good], 0, 172800000)
    assert [r["close"] for r in rows] == [104]
    assert sorted(r["raw_file"] for r in bad) == [str(i) for i in range(len(prices))]
    assert profile["unexpected_gap_count"] == 1 and profile["publication_status"] == "error"


def test_stale_threshold_is_inclusive_and_configurable():
    meta = {"received_at": "2026-12-05T01:00:00+00:00", "run_id": "t", "body_sha256": "sha", "business_raw_file": "x"}
    raw = ["0", *(["1"] * 4), "1", "1", "1", "1"]
    args = ({"symbol": "X"}, "okx", "1d", [(raw, meta)], 0, 172800000)
    assert validate_candles(*args, stale_hours=23)[2]["is_stale"]
    assert not validate_candles(*args, stale_hours=24)[2]["is_stale"]


def test_fundamental_row_preserves_negative_l2_revenue_and_rejects_excess_precision():
    asset = {"symbol": "ZK", "sector": "Layer2", "chain_name": "ZKsync Era", "tvl_slug": "", "fees_slug": "zksync-era"}
    prov = {
        k: {"received_at": "2026-12-26T03:11:09+00:00", "run_id": "r1", "body_sha256": "h", "business_raw_file": f"raw/{k}"}
        for k in ("protocols", "chains", "fees", "revenue")
    }
    bulk = {
        "protocols": [],
        "chains": [{"name": "ZKsync Era", "tvl": "8668045.449603176"}],
        "fees": [{"id": "chain#zksync-era", "slug": "zksync-era", "total24h": 213, "total7d": 1768, "total30d": 10463}],
        "revenue": [{"id": "chain#zksync-era", "slug": "zksync-era", "total24h": -50, "total7d": -144, "total30d": "3282.9999999999995"}],
    }
    row, metrics = fundamental_row(asset, bulk, prov, {})
    assert row["revenue_24h_usd"] == Decimal("-50")
    assert row["revenue_7d_usd"] == Decimal("-144")
    assert row["revenue_30d_usd"] == Decimal("3282.9999999999995")
    assert metrics["revenue_24h_usd"]["status"] == "ok"
    assert metrics["revenue_7d_usd"]["status"] == "ok"

    too_precise = {**bulk, "revenue": [{"id": "chain#zksync-era", "slug": "zksync-era", "total24h": "-0.0000000000000000001", "total7d": 0, "total30d": 0}]}
    with pytest.raises(ValidationError):
        fundamental_row(asset, too_precise, prov, {})
