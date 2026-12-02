from decimal import Decimal

from scripts.probe_market_apis import DAY, candle_profile, fundamental_profile, listing_coverage, metric, probe


def test_listing_coverage_separates_before_listing_and_real_gaps():
    def row(t):
        return [str(t), "1", "1", "1", "1", "1", "1", "1", "1"]
    profile, bars = candle_profile([row(2 * DAY), row(4 * DAY)], "okx", "1d", 0, 5 * DAY)
    result = listing_coverage(profile, bars, 0, 5 * DAY, 2 * DAY + 12 * 3_600_000)
    assert result["missing_bars"] == 3  # Original full-window measurement remains visible.
    assert result["pre_listing_bars"] == 2
    assert result["expected_available_bars"] == 3
    assert result["unexpected_missing_bars"] == 1
    assert result["available_coverage_pct"] == 200 / 3
    assert result["partial_listing_day"] == "1970-01-03T00:00:00+00:00"


def test_listing_coverage_does_not_explain_a_gap_without_listing_metadata():
    profile, bars = candle_profile([], "okx", "1d", 0, DAY)
    result = listing_coverage(profile, bars, 0, DAY, None)
    assert result["pre_listing_bars"] == 0
    assert result["unexpected_missing_bars"] == 1


def test_listing_entirely_after_window_is_not_full_coverage():
    profile, bars = candle_profile([], "okx", "1d", 0, DAY)
    result = listing_coverage(profile, bars, 0, DAY, 2 * DAY)
    assert result["expected_available_bars"] == 0
    assert result["available_coverage_pct"] is None


def test_partial_metric_keeps_total_null_and_exposes_observed_sum():
    rows = [{"id": "a", "slug": "a", "tvl": "0.00000357"},
            {"id": "b", "slug": "b", "tvl": None}]
    result = metric(rows, "tvl", True)
    assert result["status"] == "partial"
    assert result["value"] is None
    assert result["observed_partial_sum"] == "0.00000357"
    assert result["missing_sources"] == ["b"]
    assert result["coverage_pct"] == 50
    assert result["is_complete"] is False


def test_all_null_is_unavailable_while_real_zero_is_complete():
    missing = metric([{"id": "a", "slug": "a", "tvl": None}], "tvl", True)
    zero = metric([{"id": "a", "slug": "a", "tvl": "0"}], "tvl", True)
    assert missing["observed_partial_sum"] is None
    assert missing["status"] == "unavailable"
    assert zero["status"] == "ok"
    assert Decimal(zero["value"]) == 0
    assert zero["is_complete"] is True


def test_reviewed_source_absence_stays_null_and_new_data_takes_precedence():
    asset = {"chain_name": "Polkadot", "tvl_slug": "", "fees_slug": "polkadot"}
    absences = {"tvl": {"selector": "Polkadot", "reviewed_on": "2026-12-02", "reason": "no exact source row"}}
    missing = fundamental_profile(asset, [], [], [], [], absences)
    assert missing["tvl_usd"]["status"] == "source_unavailable"
    assert missing["tvl_usd"]["value"] is None
    available = fundamental_profile(asset, [], [{"name": "Polkadot", "tvl": 10}], [], [], absences)
    assert available["tvl_usd"]["status"] == "ok"
    asset["chain_name"] = "wrong-new-selector"
    assert fundamental_profile(asset, [], [], [], [], absences)["tvl_usd"]["status"] == "missing_mapping"


def test_cosmoshub_mapping_uses_chain_tvl_and_chain_fee_identity():
    asset = {"chain_name": "cosmoshub", "tvl_slug": "", "fees_slug": "cosmoshub"}
    rows = [{"id": "chain#cosmoshub", "slug": "cosmoshub", "total24h": 0, "total7d": 1, "total30d": 2}]
    result = fundamental_profile(asset, [], [{"name": "CosmosHub", "tvl": 3}], rows, rows)
    assert result["tvl_usd"]["value"] == "3"
    assert result["fees_24h_usd"]["value"] == "0"


def test_bulk_transport_failure_is_not_a_reviewed_source_absence():
    class FailedBulk:
        def get(self, label, url, params=None):
            if label == "binance/exchangeInfo":
                return {"symbols": []}
            if label == "okx/instruments":
                return {"code": "0", "data": []}
            if label == "defillama/chains":
                raise ValueError("source unavailable")
            return []

    asset = {"symbol": "DOT", "binance_symbol": "DOTUSDT", "okx_inst_id": "DOT-USDT",
             "chain_name": "polkadot", "tvl_slug": "", "fees_slug": "polkadot"}
    policy = {"defillama_snapshot_absences": {"DOT": {"tvl": {
        "selector": "polkadot", "reviewed_on": "2026-12-02", "reason": "absent row"}}}}
    report = probe(FailedBulk(), {"end": DAY, "windows": {"1h": [0, DAY], "1d": [0, DAY]},
                                 "universe": [asset], "threshold_pct": 1, "quality_policy": policy})
    assert report["assets"]["DOT"]["fundamentals"]["tvl_usd"]["status"] == "source_error"
    assert report["summary"]["http_or_parse_errors"] == 1
