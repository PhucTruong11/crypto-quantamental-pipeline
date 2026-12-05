from decimal import Decimal, getcontext

from src.ingestion.validator import validate_candles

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
