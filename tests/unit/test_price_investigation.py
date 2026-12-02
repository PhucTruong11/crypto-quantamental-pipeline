import json

import httpx

from scripts.investigate_price_discrepancies import investigate, main
from scripts.probe_market_apis import DAY, HOUR, Capture, json_text


def test_persistent_price_difference_remains_flagged_and_replays(tmp_path, monkeypatch):
    context = {"threshold_pct": 1, "cases": [{"symbol": "BTC", "binance_symbol": "BTCUSDT",
               "okx_inst_id": "BTC-USDT", "baseline": {"bar_ts": "1970-01-01T00:00:00+00:00",
               "binance_close": "100", "okx_close": "102", "diff_pct": "2"}}]}

    def handler(request):
        binance = request.url.host == "data-api.binance.vision"
        step = DAY if request.url.params.get("interval", request.url.params.get("bar")) in ["1d", "1Dutc"] else HOUR
        price = "100" if binance else "102"
        rows = []
        for ts in range(0, DAY, step):
            volume = 24 if step == DAY else 1
            row = [ts, *([price] * 4), str(volume)]
            if binance:
                row += [ts + step - 1, str(volume * int(price)), 1, "0", "0", "0"]
            else:
                row = [str(ts), *row[1:], str(volume * int(price)), str(volume * int(price)), "1"]
            rows.append(row)
        return httpx.Response(200, json=rows if binance else {"code": "0", "data": rows})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        report = investigate(Capture(tmp_path, client, pause=0), context)
    result = report["cases"][0]
    assert result["status"] == "persistent_venue_difference"
    assert result["refetched"]["over_threshold"] == 1
    assert result["refetched"]["automatic_fallback_allowed"] is False
    assert all(v["hourly_close_agrees"] for v in result["venues"].values())
    assert all(v["hourly_daily"]["mismatched_days"] == 0 for v in result["venues"].values())
    (tmp_path / "run.json").write_text(json_text(context), encoding="utf-8")
    (tmp_path / "report.json").write_text(json_text(report), encoding="utf-8")

    def deny_http(*args, **kwargs):
        raise AssertionError("replay must be offline")

    monkeypatch.setattr(httpx, "Client", deny_http)
    assert main(["--replay", str(tmp_path)]) == 0
    records = [json.loads(line) for line in (tmp_path / "manifest.jsonl").read_text().splitlines()]
    assert len({r["label"] for r in records}) == 4


def test_missing_price_evidence_is_inconclusive():
    class EmptyCapture:
        def get(self, label, url, params=None):
            return []

    context = {"threshold_pct": 1, "cases": [{"symbol": "BTC", "binance_symbol": "BTCUSDT",
               "okx_inst_id": "BTC-USDT", "baseline": {"bar_ts": "1970-01-01T00:00:00+00:00"}}]}
    assert investigate(EmptyCapture(), context)["summary"] == {"inconclusive": 1}
