from datetime import UTC, date, datetime, timedelta

import httpx
import pyarrow.parquet as pq
import pytest

from src.common.config import PipelineConfig
from src.ingestion.defillama_history import capture


def test_history_failure_retry_resume_roll_forward_and_replay(tmp_path, monkeypatch):
    monkeypatch.setattr("src.ingestion.defillama_history.TokenBucket.acquire", lambda self: None)
    sleeps = []
    monkeypatch.setattr("src.ingestion.defillama_history.time.sleep", lambda s: sleeps.append(s))
    cfg = PipelineConfig.load(symbols="ETH,AAVE,METIS", lake_uri=tmp_path)
    end = date(2026, 1, 1)
    calls = []
    ts = int(datetime(2025, 12, 31, tzinfo=UTC).timestamp())
    phase = {"fail_eth_fees_forever": True, "inject_aave_timeout": True, "inject_metis_429": True}

    def source(req):
        calls.append(str(req.url))
        path = req.url.path
        if phase["fail_eth_fees_forever"] and path.endswith("/summary/fees/ethereum") and req.url.params["dataType"] == "dailyFees":
            return httpx.Response(503)
        if phase["inject_aave_timeout"] and "/protocol/aave" in path:
            phase["inject_aave_timeout"] = False
            raise httpx.ReadTimeout("simulated stream timeout", request=req)
        if phase["inject_metis_429"] and path.endswith("/summary/fees/metis") and req.url.params["dataType"] == "dailyFees":
            phase["inject_metis_429"] = False
            return httpx.Response(429, headers={"Retry-After": "0"})
        if "/historicalChainTvl/" in path:
            return httpx.Response(200, json=[{"date": ts, "tvl": 0}, {"date": ts + 86400, "tvl": 9}])
        if "/protocol/" in path:
            return httpx.Response(200, json={"tvl": [{"date": ts, "totalLiquidityUSD": 12}]})
        slug = path.split("/")[-1]
        if slug == "metis" and req.url.params["dataType"] == "dailyRevenue":
            return httpx.Response(400)
        return httpx.Response(200, json={"slug": slug, "totalDataChart": [[ts, 3], [ts + 86400, 4]]})

    with httpx.Client(transport=httpx.MockTransport(source)) as client:
        # Exhausting retries on ETH fees fails cleanly without publishing final folder,
        # while preserving the verified ETH-tvl checkpoint in .staging/2026-01-01/raw/.
        with pytest.raises(httpx.HTTPStatusError):
            capture(cfg, end, client, retries=1)
        assert not (tmp_path / "history/defillama" / str(end)).exists()
        stage_raw = tmp_path / "history/defillama/.staging" / str(end) / "raw"
        assert (stage_raw / "ETH-tvl.gz").is_file()
        assert (stage_raw / "ETH-tvl.json").is_file()
        assert not (stage_raw / "ETH-fees.gz").exists()
        assert len(sleeps) == 1  # Backed off once before failing on retry #1

        # Next attempt resumes from ETH fees (skips ETH tvl!), recovers automatically
        # from AAVE ReadTimeout and METIS 429 Retry-After, and seals the final day folder.
        phase["fail_eth_fees_forever"] = False
        calls_before_resume = len(calls)
        assert any("/historicalChainTvl/ethereum" in u for u in calls[:calls_before_resume])
        path = capture(cfg, end, client, retries=2)
        resumed_urls = calls[calls_before_resume:]
        assert not any("/historicalChainTvl/ethereum" in u for u in resumed_urls)
        assert not (tmp_path / "history/defillama/.staging" / str(end)).exists()

        rows = pq.read_table(path / "history.parquet").to_pylist()
        assert len(rows) == 119 * 3
        last = {r["symbol"]: r for r in rows if r["metric_date"] == end - timedelta(days=1)}
        assert last["ETH"]["tvl_usd"] == 0 and last["AAVE"]["tvl_usd"] == 12
        assert last["METIS"]["revenue_status"] == "unavailable"
        assert last["METIS"]["revenue_usd"] is None
        assert max(r["metric_date"] for r in rows) < end

        second = capture(cfg, end + timedelta(days=1), client, retries=2)
        rolled = pq.read_table(second / "history.parquet").to_pylist()
        assert [r for r in rolled if r["metric_date"] < end] == [
            r for r in rows if r["metric_date"] > end - timedelta(days=119)
        ]
        assert sum(r["metric_date"] == end for r in rolled) == 3

        count = len(calls)
        assert capture(cfg, end, client, retries=2) == path and len(calls) == count

        (path / "history.parquet").write_bytes(b"damaged")
        with pytest.raises(ValueError, match="checksum"):
            capture(cfg, end, client, retries=2)
        with pytest.raises(ValueError, match="open UTC"):
            capture(cfg, datetime.now(UTC).date() + timedelta(days=1), client, retries=2)


def test_history_discards_corrupt_staging_and_respects_retry_after_cap(tmp_path, monkeypatch):
    monkeypatch.setattr("src.ingestion.defillama_history.TokenBucket.acquire", lambda self: None)
    monkeypatch.setattr("src.ingestion.defillama_history.time.sleep", lambda _: None)
    cfg = PipelineConfig.load(symbols="ETH", lake_uri=tmp_path)
    end = date(2026, 1, 2)
    ts = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())

    # Seed a tampered staged .gz (bad SHA-256) and a stray .part file; capture must re-fetch cleanly.
    stage_raw = tmp_path / "history/defillama/.staging" / str(end) / "raw"
    stage_raw.mkdir(parents=True)
    (stage_raw / "ETH-tvl.gz").write_bytes(b"corrupted-gzip")
    (stage_raw / "ETH-tvl.json").write_text(
        '{"request_url":"https://api.llama.fi/v2/historicalChainTvl/ethereum","status":200,'
        '"received_at":"2026-01-02T00:00:00+00:00","sha256":"deadbeef"}',
        encoding="utf-8",
    )
    (stage_raw / "ETH-fees.gz.part").write_bytes(b"half-written")

    seen_urls = []

    def source(req):
        seen_urls.append(str(req.url))
        if "/historicalChainTvl/" in req.url.path:
            return httpx.Response(200, json=[{"date": ts, "tvl": 100}])
        return httpx.Response(200, json={"slug": "ethereum", "totalDataChart": [[ts, 5]]})

    with httpx.Client(transport=httpx.MockTransport(source)) as client:
        path = capture(cfg, end, client, retries=2)
        assert any("/historicalChainTvl/ethereum" in u for u in seen_urls)
        assert not (path / "raw/ETH-fees.gz.part").exists()

    # Retry-After > 60s fails fast instead of waiting out the budget.
    cap_calls = 0

    def slow_429(_req):
        nonlocal cap_calls
        cap_calls += 1
        return httpx.Response(429, headers={"Retry-After": "120"})

    with httpx.Client(transport=httpx.MockTransport(slow_429)) as client:
        with pytest.raises(httpx.HTTPStatusError):
            capture(cfg, end + timedelta(days=1), client, retries=3)
    assert cap_calls == 1
