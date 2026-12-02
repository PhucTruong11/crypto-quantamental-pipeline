import gzip
import hashlib
import json
from decimal import Decimal

import httpx
import pytest

from scripts.probe_market_apis import (
    DAY, HOUR, Capture, ReplayCapture, candle_profile, fetch_candles,
    fundamental_profile, main, probe, reconcile, write_report,
)


def binance_row(ts, price="0.00000357"):
    return [ts, price, price, price, price, "2", ts + HOUR - 1,
            "0.00000714", 1, "1", "0.00000357", "0"]


def test_profile_detects_gaps_duplicates_invalid_and_open_candles():
    bad = binance_row(HOUR)
    bad[2] = "0.00000001"
    rows = [binance_row(0), binance_row(0), bad, binance_row(3 * HOUR)]
    profile, bars = candle_profile(rows, "binance", "1h", 0, 3 * HOUR)
    assert profile["duplicate_keys"] == 1
    assert profile["invalid_rows"] == 1
    assert profile["open_or_future_rows"] == 1
    assert profile["missing_bars"] == 2
    assert profile["coverage_pct"] == pytest.approx(100 / 3)
    assert bars[0]["close"] == Decimal("0.00000357")


@pytest.mark.parametrize("price", ["NaN", "Infinity", "-1", "0"])
def test_nonfinite_or_nonpositive_prices_fail(price):
    profile, _ = candle_profile([binance_row(0, price)], "binance", "1h", 0, HOUR)
    assert profile["invalid_rows"] == 1


def test_okx_confirmation_and_utc_boundaries():
    rows = [[str(t), "1", "2", "0.5", "1", "3", "3", "3", c]
            for t, c in [(0, "1"), (DAY, "0"), (2 * DAY, "1")]]
    profile, bars = candle_profile(rows, "okx", "1d", 0, 2 * DAY)
    assert profile["unconfirmed_rows"] == 1
    assert profile["open_or_future_rows"] == 1
    assert profile["missing_bars"] == 1
    assert bars[0]["quote_volume"] == Decimal("3")


def test_raw_capture_preserves_bytes_and_retry_evidence(tmp_path):
    replies = iter([httpx.Response(429, headers={"Retry-After": "0"}, content=b'{}'),
                    httpx.Response(200, content=b'{ "value": 0.00000357 }')])
    with httpx.Client(transport=httpx.MockTransport(lambda _: next(replies))) as client:
        capture = Capture(tmp_path, client, retries=1, pause=0)
        assert capture.get("test", "https://example.test/data")["value"] == Decimal("0.00000357")
    records = [json.loads(s) for s in (tmp_path / "manifest.jsonl").read_text().splitlines()]
    assert [r["status"] for r in records] == [429, 200]
    body = gzip.decompress((tmp_path / records[-1]["file"]).read_bytes())
    assert body == b'{ "value": 0.00000357 }'
    assert records[-1]["body_sha256"] == hashlib.sha256(body).hexdigest()


def test_pagination_is_bounded_and_retains_unexpected_empty(tmp_path):
    seen = []

    def handle(request):
        seen.append(int(request.url.params["startTime"]))
        rows = [binance_row(0)] if len(seen) == 1 else []
        return httpx.Response(200, json=rows)

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        capture = Capture(tmp_path, client, pause=0)
        rows = fetch_candles(capture, "binance", "BTCUSDT", "1h", 0, 2 * HOUR)
    assert seen == [0, HOUR]
    assert candle_profile(rows, "binance", "1h", 0, 2 * HOUR)[0]["missing_bars"] == 1


def test_defi_parent_aggregation_nulls_and_ambiguous_keys():
    asset = {"chain_name": "", "tvl_slug": "aave", "fees_slug": "aave"}
    children = [{"id": "1", "slug": "aave-v2", "parentProtocol": "parent#aave",
                 "tvl": 10, "total24h": None, "total7d": 0, "total30d": 5},
                {"id": "2", "slug": "aave-v3", "parentProtocol": "parent#aave",
                 "tvl": 20, "total24h": 2, "total7d": 0, "total30d": 5}]
    result = fundamental_profile(asset, children, [], children, children)
    assert result["tvl_usd"]["value"] == "30"
    assert result["fees_24h_usd"]["status"] == "partial"
    assert result["fees_24h_usd"]["value"] is None
    assert result["fees_24h_usd"]["observed_partial_sum"] == "2"
    assert result["fees_7d_usd"]["value"] == "0"
    parent = {"id": "p", "slug": "aave", "tvl": 100}
    assert fundamental_profile(asset, [parent, *children], [], [], [])["tvl_usd"]["value"] == "100"
    assert fundamental_profile(asset, [children[0]] * 2, [], [], [])["tvl_usd"]["status"] == "ambiguous_mapping"
    asset["tvl_slug"] = "unmapped"
    assert fundamental_profile(asset, children, [], [], [])["tvl_usd"]["status"] == "missing_mapping"


def test_reconciliation_uses_matching_keys_and_reports_outliers():
    left = {0: {"close": Decimal("100")}, DAY: {"close": Decimal("2")}}
    right = {0: {"close": Decimal("102")}, 2 * DAY: {"close": Decimal("2")}}
    result = reconcile(left, right, Decimal("1"))
    assert result["matched_bars"] == 1
    assert result["over_threshold"] == 1
    assert result["max_close_diff_pct"] == "2.00"


def test_replay_uses_saved_bytes_and_rejects_tampering(tmp_path):
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=[1]))) as client:
        Capture(tmp_path, client, pause=0).get("sample", "https://example.test/data")
    assert ReplayCapture(tmp_path).get("sample", "https://example.test/data") == [1]
    record = json.loads((tmp_path / "manifest.jsonl").read_text())
    (tmp_path / record["file"]).write_bytes(gzip.compress(b"[2]"))
    with pytest.raises(ValueError, match="checksum"):
        ReplayCapture(tmp_path).get("sample", "https://example.test/data")


def test_complete_probe_replays_without_http_and_preserves_decimal_report(tmp_path, monkeypatch):
    asset = {"symbol": "BTC", "binance_symbol": "BTCUSDT", "okx_inst_id": "BTC-USDT",
             "chain_name": "", "tvl_slug": "", "fees_slug": ""}
    context = {"end": DAY, "windows": {"1h": [0, DAY], "1d": [0, DAY]},
               "universe": [asset], "threshold_pct": 1}

    def handle(request):
        path = request.url.path
        if path.endswith("exchangeInfo"):
            data = {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING",
                                 "baseAsset": "BTC", "quoteAsset": "USDT"}]}
        elif path.endswith("instruments"):
            data = {"code": "0", "data": [{"instId": "BTC-USDT", "state": "live",
                                            "baseCcy": "BTC", "quoteCcy": "USDT"}]}
        elif path.endswith("klines"):
            if request.url.params["interval"] == "1h":
                data = [binance_row(t) for t in range(0, DAY, HOUR)]
            else:
                data = [binance_row(0)]
                data[0][6] = DAY - 1
        elif path.endswith("history-candles"):
            data = {"code": "0", "data": [["0", *(["0.00000357"] * 4), "2", "2", "2", "1"]]}
        elif path.endswith("fees"):
            data = {"protocols": []}
        else:
            data = []
        return httpx.Response(200, json=data)

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        report = probe(Capture(tmp_path, client, pause=0), context)
    write_report(tmp_path, report, "report")
    (tmp_path / "run.json").write_text(json.dumps(context), encoding="utf-8")

    def deny_http(*args, **kwargs):
        raise AssertionError("offline replay must not construct an HTTP client")

    monkeypatch.setattr(httpx, "Client", deny_http)
    assert main(["--replay", str(tmp_path)]) == 0


def test_binance_shared_weight_exhaustion_stops_further_requests(tmp_path):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, headers={"X-MBX-USED-WEIGHT-1M": "3100"}, json=[])

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        capture = Capture(tmp_path, client, pause=0)
        with pytest.raises(ValueError, match="weight"):
            capture.get("first", "https://data-api.binance.vision/api/v3/klines")
        with pytest.raises(ValueError, match="blocked"):
            capture.get("second", "https://data-api.binance.vision/api/v3/klines")
    assert len(requests) == 1


def test_business_error_200_and_schema_drift_fail_instead_of_looking_empty(tmp_path):
    replies = iter([httpx.Response(200, json={"code": "51000", "msg": "bad instrument"}),
                    httpx.Response(200, json={"error": "unexpected schema"})])
    with httpx.Client(transport=httpx.MockTransport(lambda _: next(replies))) as client:
        capture = Capture(tmp_path, client, pause=0)
        with pytest.raises(ValueError, match="51000"):
            capture.get("test", "https://www.okx.com/api/v5/market/history-candles")
        with pytest.raises(ValueError, match="schema"):
            capture.get("defillama/protocols", "https://api.llama.fi/protocols")


def test_retry_after_over_budget_is_saved_and_not_retried(tmp_path):
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(429, headers={"Retry-After": "120"}, content=b"rate limited")

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(ValueError, match="wait budget"):
            Capture(tmp_path, client, pause=0).get("test", "https://example.test/data")
    assert len(requests) == 1
    assert json.loads((tmp_path / "manifest.jsonl").read_text())["status"] == 429


def test_okx_pagination_uses_earlier_than_cursor_and_stops_on_repeated_page(tmp_path):
    cursors = []

    def handle(request):
        cursors.append(request.url.params["after"])
        assert request.url.params["bar"] == "1Dutc"
        return httpx.Response(200, json={"code": "0", "data": [
            [str(DAY), "1", "1", "1", "1", "1", "1", "1", "1"]]})

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(ValueError, match="did not advance"):
            fetch_candles(Capture(tmp_path, client, pause=0), "okx", "BTC-USDT", "1d", 0, 2 * DAY)
    assert cursors == [str(2 * DAY), str(DAY)]
