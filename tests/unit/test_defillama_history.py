from datetime import UTC, date, datetime, timedelta

import httpx
import pyarrow.parquet as pq
import pytest

from src.common.config import PipelineConfig
from src.ingestion.defillama_history import capture


def test_history_failure_retry_roll_forward_and_replay(tmp_path, monkeypatch):
    monkeypatch.setattr("src.ingestion.defillama_history.TokenBucket.acquire", lambda self: None)
    cfg = PipelineConfig.load(symbols="ETH,AAVE,METIS", lake_uri=tmp_path)
    end = date(2026, 1, 1)
    calls = []
    ts = int(datetime(2025, 12, 31, tzinfo=UTC).timestamp())

    def source(req):
        calls.append(req)
        path = req.url.path
        if len(calls) == 2:
            return httpx.Response(503)
        if "/historicalChainTvl/" in path:
            return httpx.Response(200, json=[{"date": ts, "tvl": 0}, {"date": ts+86400, "tvl": 9}])
        if "/protocol/" in path:
            return httpx.Response(200, json={"tvl": [{"date": ts, "totalLiquidityUSD": 12}]})
        slug = path.split("/")[-1]
        if slug == "metis" and req.url.params["dataType"] == "dailyRevenue":
            return httpx.Response(400)
        return httpx.Response(200, json={"slug": slug, "totalDataChart": [[ts, 3], [ts+86400, 4]]})

    with httpx.Client(transport=httpx.MockTransport(source)) as client:
        with pytest.raises(httpx.HTTPStatusError):
            capture(cfg, end, client)
        assert not list((tmp_path / "history/defillama").iterdir())
        path = capture(cfg, end, client)
        rows = pq.read_table(path / "history.parquet").to_pylist()
        assert len(rows) == 119 * 3
        last = {r["symbol"]: r for r in rows if r["metric_date"] == end - timedelta(days=1)}
        assert last["ETH"]["tvl_usd"] == 0 and last["AAVE"]["tvl_usd"] == 12
        assert last["METIS"]["revenue_status"] == "unavailable"
        assert last["METIS"]["revenue_usd"] is None
        assert max(r["metric_date"] for r in rows) < end
        second = capture(cfg, end + timedelta(days=1), client)
        rolled = pq.read_table(second / "history.parquet").to_pylist()
        assert [r for r in rolled if r["metric_date"] < end] == [
            r for r in rows if r["metric_date"] > end - timedelta(days=119)]
        assert sum(r["metric_date"] == end for r in rolled) == 3
        count = len(calls)
        assert capture(cfg, end, client) == path and len(calls) == count
        (path / "history.parquet").write_bytes(b"damaged")
        with pytest.raises(ValueError, match="checksum"):
            capture(cfg, end, client)
        with pytest.raises(ValueError, match="open UTC"):
            capture(cfg, datetime.now(UTC).date() + timedelta(days=1), client)
