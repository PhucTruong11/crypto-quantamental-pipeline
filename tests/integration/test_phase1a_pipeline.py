from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from src.common.config import PipelineConfig
from src.ingestion.batch_runner import InjectedFault, make_context, run
from src.providers.market import DAY, HOUR


class MemoryState:
    def __init__(self):
        self.marks, self.tasks, self.runs = {}, [], {}

    def acquire(self, root):
        pass

    def release(self):
        pass

    def begin(self, run_id):
        self.runs[run_id] = "running"

    def finish(self, run_id, report):
        self.runs[run_id] = report["status"]

    def get_watermark(self, symbol, dataset):
        return self.marks.get((symbol, dataset))

    def record(self, run_id, symbol, dataset, status, rows, detail, watermark=None):
        self.tasks.append((symbol, dataset, status))
        if watermark is not None and status == "ok":
            self.marks[symbol, dataset] = max(watermark, self.marks.get((symbol, dataset), watermark))


def fixture_client(requests, price="100"):
    def handle(request):
        requests.append(str(request.url))
        path, params = request.url.path, request.url.params
        if path.endswith("exchangeInfo"):
            body = {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING", "baseAsset": "BTC", "quoteAsset": "USDT"}]}
        elif path.endswith("instruments"):
            body = {"code": "0", "data": [{"instId": "BTC-USDT", "state": "live", "baseCcy": "BTC", "quoteCcy": "USDT"}]}
        elif path.endswith("klines"):
            step = HOUR if params["interval"] == "1h" else DAY
            body = [[t, price, price, price, price, "1", t + step - 1, price, 1, "0", "0", "0"]
                    for t in range(int(params["startTime"]), int(params["endTime"]) + 1, step)]
        elif path.endswith("history-candles"):
            end = int(params["after"])
            body = {"code": "0", "data": [[str(end - n * DAY), price, price, price, price, "1", price, price, "1"]
                    for n in range(1, int(params["limit"]) + 1)]}
        elif path.endswith("fees"):
            body = {"protocols": [{"id": "btc", "slug": "bitcoin", "total24h": 0, "total7d": 1, "total30d": 2}]}
        elif path.endswith("chains"):
            body = [{"name": "Bitcoin", "tvl": 3}]
        else:
            body = []
        return httpx.Response(200, json=body)
    return httpx.Client(transport=httpx.MockTransport(handle))


def config(root):
    cfg = PipelineConfig.load("BTC", str(root))
    cfg.values["windows"] |= {"hourly_init_hours": 6, "daily_init_days": 2, "daily_lookback_days": 1}
    return cfg


def test_full_pipeline_cross_midnight_overlap_and_offline_raw_replay(tmp_path, monkeypatch):
    cfg, state, calls = config(tmp_path / "source"), MemoryState(), []
    end = datetime(1970, 1, 3, 2, tzinfo=UTC)
    with fixture_client(calls) as client:
        first = run(cfg, state, end=end, client=client)
    assert first["status"] == "completed" and first["source_api_requests"] == 9
    assert first["audit"]["binance_ohlcv_1h"]["rows"] == 6
    assert len(list((cfg.lake_root / "bronze/binance_ohlcv_1h").glob("dt=*"))) == 2
    with fixture_client(calls) as client:
        second = run(cfg, state, end=end, client=client)
    assert second["status"] == "completed"
    assert first["audit"] == second["audit"]
    assert all(t["watermark_after"] >= t["watermark_before"] for t in second["tasks"] if t["watermark_before"])
    assert all(r["duplicate_keys"] == 0 and r["wrong_partitions"] == 0 for r in second["audit"].values())

    def no_http(*args, **kwargs):
        raise AssertionError("Replay must never create an HTTP client")
    monkeypatch.setattr(httpx, "Client", no_http)
    target = replace(cfg, lake_root=tmp_path / "replay")
    replay = run(target, MemoryState(), job="replay-from-raw", replay_run=Path(first["archive"]), source_root=cfg.lake_root)
    assert replay["source_api_requests"] == 0
    assert replay["audit"] == first["audit"]
    assert replay["raw_checksums_verified"] == 9


@pytest.mark.parametrize("fault", ["before_bronze", "before_commit"])
def test_fault_never_advances_watermark_and_retry_recovers(tmp_path, fault):
    cfg, state = config(tmp_path), MemoryState()
    with fixture_client([]) as client:
        with pytest.raises(InjectedFault):
            run(cfg, state, "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client, fault=fault)
    assert not state.marks
    assert "failed" in state.runs.values()
    with fixture_client([]) as client:
        recovered = run(cfg, state, "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    assert recovered["status"] == "completed"
    assert recovered["audit"]["binance_ohlcv_1h"]["rows"] == 6
    assert recovered["audit"]["binance_ohlcv_1h"]["duplicate_keys"] == 0


def test_old_raw_cannot_revert_new_price_or_watermark(tmp_path):
    cfg, state = config(tmp_path), MemoryState()
    end = datetime(1970, 1, 3, 2, tzinfo=UTC)
    with fixture_client([], "100") as client:
        old = run(cfg, state, "hourly", end, client=client)
    with fixture_client([], "101") as client:
        newer = run(cfg, state, "hourly", end, client=client)
    marks = state.marks.copy()
    replayed = run(cfg, state, "replay-from-raw", replay_run=Path(old["archive"]), source_root=cfg.lake_root)
    assert replayed["audit"] == newer["audit"]
    assert state.marks == marks


def test_binance_and_okx_have_independent_watermark_windows(tmp_path):
    cfg, state = config(tmp_path), MemoryState()
    cfg.values["windows"]["daily_init_days"] = 365
    state.marks["BTC", "binance_ohlcv_1d"] = datetime(1970, 1, 9, tzinfo=UTC)
    context = make_context(cfg, state, "daily", datetime(1970, 1, 10, tzinfo=UTC))
    own = context["asset_windows"]["BTC"]
    assert own["binance_1d"][0] != own["okx_1d"][0]
    assert own["okx_1d"] == context["windows"]["1d"]
