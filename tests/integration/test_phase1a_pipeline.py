from dataclasses import replace
from datetime import UTC, datetime
import json
from pathlib import Path

import httpx
import pytest

from src.common.config import PipelineConfig
from src.ingestion.batch_runner import InjectedFault, make_context, run
from src.ingestion.universe import build_snapshot, membership_changes
from src.providers.market import DAY, HOUR


class MemoryState:
    def __init__(self):
        self.marks, self.tasks, self.runs = {}, [], {}
        self.selections, self.snapshots, self.seen = [], {}, set()

    def acquire(self, root):
        pass

    def release(self):
        pass

    def begin(self, run_id):
        self.runs[run_id] = "running"

    def activate_universe(self, snapshot, run_id):
        version = snapshot["version"]
        current = {a["symbol"] for a in snapshot["assets"]}
        previous = {a["symbol"] for a in self.snapshots[self.selections[-1]["universe_version"]]["assets"]} if self.selections else set()
        changes = membership_changes(previous, current, self.seen)
        if not self.selections or self.selections[-1]["universe_version"] != version:
            self.snapshots[version] = snapshot
            self.selections.append({"selection_seq": len(self.selections) + 1,
                "universe_version": version, "effective_from": datetime.now(UTC).isoformat(),
                "selected_by_run": run_id})
            self.seen |= current
        return self.selections[-1] | changes

    def finish(self, run_id, report):
        self.runs[run_id] = report["status"]

    def get_watermark(self, symbol, dataset):
        return self.marks.get((symbol, dataset))

    def record(self, run_id, symbol, dataset, status, rows, detail, watermark=None):
        self.tasks.append((symbol, dataset, status))
        if watermark is not None and status == "ok":
            self.marks[symbol, dataset] = max(watermark, self.marks.get((symbol, dataset), watermark))


def fixture_client(requests, price="100", assets=None):
    assets = assets or [{"symbol": "BTC", "binance_symbol": "BTCUSDT", "okx_inst_id": "BTC-USDT"}]
    def handle(request):
        requests.append(str(request.url))
        path, params = request.url.path, request.url.params
        if path.endswith("exchangeInfo"):
            body = {"symbols": [{"symbol": a["binance_symbol"], "status": "TRADING", "baseAsset": a["symbol"], "quoteAsset": "USDT"} for a in assets]}
        elif path.endswith("instruments"):
            body = {"code": "0", "data": [{"instId": a["okx_inst_id"], "state": "live", "baseCcy": a["symbol"], "quoteCcy": "USDT"} for a in assets]}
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
        elif path.endswith("protocols"):
            body = [{"slug": "fixture", "tvl": 1}]
        else:
            body = []
        return httpx.Response(200, json=body)
    return httpx.Client(transport=httpx.MockTransport(handle))


def config(root):
    cfg = PipelineConfig.load("BTC", str(root))
    cfg.values["windows"] |= {"hourly_init_hours": 6, "daily_init_days": 2, "daily_lookback_days": 1}
    return cfg


def test_defillama_capture_once_and_retry_import(tmp_path, monkeypatch):
    from src.ingestion.defillama_snapshot import capture_today, import_pending

    cfg, state, calls = config(tmp_path), MemoryState(), []
    with fixture_client(calls) as client:
        first = capture_today(cfg, client)
        assert capture_today(cfg, client) == first
    assert len(calls) == 4 and all(url.startswith("https://api.llama.fi/") for url in calls)
    assert not (tmp_path / "bronze").exists()
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: pytest.fail("HTTP during replay"))
    with pytest.raises(InjectedFault):
        import_pending(cfg, state, fault="before_commit")
    assert not state.marks
    reports = import_pending(cfg, state)
    assert len(reports) == 1 and reports[0]["source_api_requests"] == 0
    assert reports[0]["audit"]["defillama_daily"]["rows"] == 1
    assert reports[0]["tasks"][0]["rows_written"] == 0
    assert set(state.marks) == {("BTC", "defillama_daily")}
    assert import_pending(cfg, state) == []
    assert capture_today(cfg) == first


def test_defillama_utc_boundary_and_pending_days(tmp_path, monkeypatch):
    from src.ingestion import defillama_snapshot as snapshots
    from src.providers import market

    class Clock(datetime):
        day_number = 1

        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 1, cls.day_number, 0, 15, tzinfo=UTC)

    cfg, state = PipelineConfig.load(lake_uri=tmp_path), MemoryState()
    monkeypatch.setattr(snapshots, "datetime", Clock)
    class NextDay(Clock):
        day_number = 2

    monkeypatch.setattr(market, "datetime", NextDay)
    with fixture_client([]) as client:
        # Request starts on an earlier day than the receipts.
        with pytest.raises(ValueError, match="UTC day changed"):
            snapshots.capture_today(cfg, client)
        assert snapshots.import_pending(cfg, state) == []
        monkeypatch.setattr(market, "datetime", Clock)
        snapshots.capture_today(cfg, client)
        Clock.day_number = 3
        snapshots.capture_today(cfg, client)
    reports = snapshots.import_pending(cfg, state)
    assert [r["audit"]["defillama_daily"]["rows"] for r in reports] == [50, 100]
    assert len(state.marks) == 50
    assert set(state.marks.values()) == {datetime(2026, 1, 3, tzinfo=UTC)}
    assert not (tmp_path / "bronze/defillama_daily/dt=2026-01-02").exists()


def test_defillama_incomplete_capture_and_corrupt_raw(tmp_path):
    from src.ingestion.defillama_snapshot import capture_today, import_pending

    cfg, state = config(tmp_path), MemoryState()
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(403))) as client:
        with pytest.raises(ValueError, match="Incomplete"):
            capture_today(cfg, client)
    assert import_pending(cfg, state) == []
    with fixture_client([]) as client:
        folder = capture_today(cfg, client)
    entry = json.loads((folder / "manifest.jsonl").read_text().splitlines()[0])
    (tmp_path / entry["business_raw_file"]).write_bytes(b"broken")
    with pytest.raises(OSError):
        import_pending(cfg, state)
    assert not state.marks and not (tmp_path / "bronze").exists()


def test_full_pipeline_cross_midnight_overlap_and_offline_raw_replay(tmp_path, monkeypatch):
    cfg, state, calls = config(tmp_path / "source"), MemoryState(), []
    end = datetime(1970, 1, 3, 2, tzinfo=UTC)
    with fixture_client(calls) as client:
        first = run(cfg, state, end=end, client=client)
    assert first["status"] == "completed" and first["source_api_requests"] == 9
    assert first["audit"]["binance_ohlcv_1h"]["rows"] == 6
    context = json.loads((Path(first["archive"]) / "context.json").read_text())
    assert len(context["universe"]) == 1 and context["universe_snapshot"]["asset_count"] == 50
    assert len(list((cfg.lake_root / "bronze/binance_ohlcv_1h").glob("dt=*"))) == 2
    with fixture_client(calls) as client:
        second = run(cfg, state, end=end, client=client)
    assert second["status"] == "completed"
    assert first["audit"] == second["audit"]
    assert len(state.selections) == 1 and not second["universe_selection"]["new_symbols"]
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
    assert sum(t["rows_written"] for t in replay["tasks"]) == 11
    with pytest.raises(ValueError, match="not captured"):
        run(target, MemoryState(), job="replay-from-raw", replay_run=Path(first["archive"]),
            source_root=cfg.lake_root, replay_symbols="ETH")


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
    assert replayed["tasks"][0]["rows_written"] == 0
    assert replayed["tasks"][0]["merge_counts"]["skipped"] == 6


def test_hourly_outage_extends_beyond_lookback(tmp_path):
    cfg, state = config(tmp_path), MemoryState()
    state.marks["BTC", "binance_ohlcv_1h"] = datetime(1970, 1, 2, 3, tzinfo=UTC)
    cfg.values["windows"]["hourly_lookback_hours"] = 3
    context = make_context(cfg, state, "hourly", datetime(1970, 1, 2, 9, tzinfo=UTC))
    assert context["asset_windows"]["BTC"]["binance_1h"] == [DAY, DAY + 9 * HOUR]


def test_binance_and_okx_have_independent_watermark_windows(tmp_path):
    cfg, state = config(tmp_path), MemoryState()
    cfg.values["windows"]["daily_init_days"] = 365
    state.marks["BTC", "binance_ohlcv_1d"] = datetime(1970, 1, 9, tzinfo=UTC)
    context = make_context(cfg, state, "daily", datetime(1970, 1, 10, tzinfo=UTC))
    own = context["asset_windows"]["BTC"]
    assert own["binance_1d"][0] != own["okx_1d"][0]
    assert own["okx_1d"] == context["windows"]["1d"]


def test_50_member_rotation_retains_history_and_resumes_returning_watermark(tmp_path, monkeypatch):
    cfg = PipelineConfig.load(lake_uri=str(tmp_path))
    cfg.values["windows"]["hourly_init_hours"] = 4
    original = cfg.universe
    xyz = original[0] | {"symbol": "XYZ", "binance_symbol": "XYZUSDT", "okx_inst_id": "XYZ-USDT"}
    rotated = [a for a in original if a["symbol"] != "BTC"] + [xyz]
    second_cfg = replace(cfg, universe=rotated, universe_snapshot=build_snapshot(rotated, 50))
    state, calls = MemoryState(), []
    with fixture_client(calls, assets=original + [xyz]) as client:
        first = run(cfg, state, "hourly", datetime(1970, 1, 2, 2, tzinfo=UTC), client=client)
        btc_mark = state.marks["BTC", "binance_ohlcv_1h"]
        second = run(second_cfg, state, "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
        assert state.marks["BTC", "binance_ohlcv_1h"] == btc_mark
        assert second["universe_selection"]["new_symbols"] == ["XYZ"]
        assert second["universe_selection"]["removed_symbols"] == ["BTC"]
        assert second["audit"]["binance_ohlcv_1h"]["symbols"]["BTC"] == 4
        third = run(cfg, state, "hourly", datetime(1970, 1, 4, 2, tzinfo=UTC), client=client)
    assert all(r["status"] == "completed" for r in [first, second, third])
    assert third["universe_version"] == first["universe_version"] != second["universe_version"]
    assert third["universe_selection"]["returning_symbols"] == ["BTC"]
    task = next(t for t in third["tasks"] if t["symbol"] == "BTC")
    assert task["watermark_before"] == btc_mark and task["watermark_after"] > btc_mark
    assert third["audit"]["binance_ohlcv_1h"]["symbols"]["BTC"] == 52
    assert third["audit"]["binance_ohlcv_1h"]["symbols"]["XYZ"] == 4
    assert third["audit"]["binance_ohlcv_1h"]["duplicate_keys"] == 0
    assert len(state.selections) == 3 and len(state.snapshots) == 2
    assert len(list((cfg.lake_root / "universe/versions").glob("*.json"))) == 2

    before = state.marks.copy()
    monkeypatch.setattr(httpx, "Client", lambda *a, **kw: pytest.fail("Replay must be offline"))
    replay = run(cfg, state, "replay-from-raw", replay_run=Path(second["archive"]),
                 source_root=cfg.lake_root, replay_symbols="XYZ")
    assert replay["status"] == "completed" and replay["source_api_requests"] == 0
    assert replay["universe_version"] == second["universe_version"]
    assert replay["audit"] == third["audit"] and state.marks == before
    assert len(state.selections) == 3 and state.selections[-1]["universe_version"] == first["universe_version"]


@pytest.mark.parametrize("field", ["label", "run_id", "url", "attempt", "status", "decoded_bytes"])
def test_manifest_identity_is_checked_before_any_publication(tmp_path, field):
    cfg = config(tmp_path / "source")
    with fixture_client([]) as client:
        initial = run(cfg, MemoryState(), "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    folder = Path(initial["archive"])
    path = folder / "manifest.jsonl"
    records = [json.loads(line) for line in path.read_text().splitlines()]
    record = next(r for r in records if "/BTCUSDT/" in r["label"])
    record[field] = {"label": "binance/ETHUSDT/1h/0", "run_id": "wrong", "url": "https://example.org",
                     "attempt": 2, "status": 429, "decoded_bytes": 0}[field]
    path.write_text("".join(json.dumps(r) + "\n" for r in records))
    target, state = replace(cfg, lake_root=tmp_path / "target"), MemoryState()
    with pytest.raises(ValueError, match="provenance"):
        run(target, state, "replay-from-raw", replay_run=folder)
    assert not state.marks and not list(target.lake_root.rglob("*.parquet"))


def test_noop_replay_verifies_once_and_cached_audit_detects_external_changes(tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    from src.common.lake_writer import LocalLakeWriter
    from src.ingestion.audit import audit_lake
    from src.ingestion.cli import main

    cfg, state = config(tmp_path), MemoryState()
    with fixture_client([]) as client:
        first = run(cfg, state, "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    calls, writes = [], []
    read_raw, record = LocalLakeWriter.read_raw, state.record

    def track(*args):
        writes.append(args[4])
        record(*args)

    monkeypatch.setattr(state, "record", track)
    monkeypatch.setattr(LocalLakeWriter, "read_raw", staticmethod(lambda p: calls.append(p) or read_raw(p)))
    replay = run(cfg, state, "replay-from-raw", replay_run=Path(first["archive"]))
    assert len(calls) == replay["raw_checksums_verified"] == 2
    assert writes == [0] and replay["tasks"][0]["rows"] == 6
    assert replay["audit"] == first["audit"] == audit_lake(tmp_path)
    assert replay["audit_stats"]["reused_partitions"] == 2
    assert replay["freshness"]["binance_ohlcv_1h"]["BTC"]["lag_intervals"] > 0
    assert main(["audit", "--lake-uri", str(tmp_path)]) == 0
    file = next(tmp_path.rglob("*.parquet"))
    table = pq.ParquetFile(file).read()
    pq.write_table(table.take([0, 0]), file)
    assert main(["audit", "--lake-uri", str(tmp_path)]) == 2
    damaged = run(cfg, state, "replay-from-raw", replay_run=Path(first["archive"]))
    assert damaged["status"] == "partial"
    assert damaged["audit"]["binance_ohlcv_1h"]["duplicate_keys"] == 1
    assert damaged["audit"] == audit_lake(tmp_path)


def test_short_lookback_cannot_replace_a_lost_day(tmp_path):
    cfg, state = config(tmp_path), MemoryState()
    cfg.values["windows"]["hourly_lookback_hours"] = 1
    with fixture_client([]) as client:
        run(cfg, state, "hourly", datetime(1970, 1, 3, 6, tzinfo=UTC), client=client)
        marks = state.marks.copy()
        day = tmp_path / "bronze/binance_ohlcv_1h/dt=1970-01-03"
        parked = day.rename(tmp_path / "parked")
        end = datetime(1970, 1, 3, 7, tzinfo=UTC)
        with pytest.raises(ValueError, match="Missing audited"):
            run(cfg, state, "hourly", end, client=client)
        assert state.marks == marks and not day.exists()
        parked.rename(day)
        recovered = run(cfg, state, "hourly", end, client=client)
        assert recovered["audit"]["binance_ohlcv_1h"]["rows"] == 7
        assert state.marks["BTC", "binance_ohlcv_1h"] == datetime(1970, 1, 3, 6, tzinfo=UTC)


@pytest.mark.parametrize("missing", ["day", "dataset"])
def test_writer_cannot_certify_a_missing_bronze_partition(tmp_path, missing):
    from src.ingestion.audit import audit_lake, verify_audit

    with fixture_client([]) as client:
        first = run(config(tmp_path), MemoryState(), "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    cache = tmp_path / ".bronze-audit-v1.json"
    original = cache.read_bytes()
    dataset = tmp_path / "bronze/binance_ohlcv_1h"
    target = dataset if missing == "dataset" else dataset / "dt=1970-01-02"
    parked = target.rename(tmp_path / "parked")
    with pytest.raises(ValueError, match="Missing audited"):
        audit_lake(tmp_path, reuse=True)
    assert cache.read_bytes() == original
    parked.rename(target)
    assert audit_lake(tmp_path, reuse=True) == verify_audit(tmp_path) == first["audit"]


def test_hourly_verifies_every_bronze_file_without_rebuilding_audit(tmp_path, monkeypatch):
    from src.ingestion import audit, cli

    requests = []
    with fixture_client(requests) as client:
        report = run(config(tmp_path), MemoryState(), "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    assert len(requests) == 2 and all("binance" in url for url in requests)
    cache = tmp_path / ".bronze-audit-v1.json"
    original = cache.read_bytes()
    monkeypatch.setattr(audit, "scan_dataset", lambda *_: pytest.fail("unexpected Parquet decode"))
    assert audit.verify_audit(tmp_path) == report["audit"]
    args = ["audit", "--lake-uri", str(tmp_path), "--verify-cache"]
    assert cli.main(args) == 0
    assert cache.read_bytes() == original
    file = next(tmp_path.rglob("*.parquet"))
    content = file.read_bytes()
    file.write_bytes(content[:-1] + b"!")
    with pytest.raises(SystemExit, match="2"):
        cli.main(args)
    file.write_bytes(content)
    assert cli.main(args) == 0
    file.parent.rename(file.parent.with_name("other"))
    with pytest.raises(ValueError, match="partition"):
        audit.verify_audit(tmp_path)
    file.parent.with_name("other").rename(file.parent)
    file.parent.parent.rename(tmp_path / "moved")
    with pytest.raises(ValueError, match="dataset"):
        audit.verify_audit(tmp_path)
    (tmp_path / "moved").rename(file.parent.parent)
    cache.write_bytes(b"{}")
    with pytest.raises(ValueError, match="cache"):
        audit.verify_audit(tmp_path)


@pytest.mark.parametrize("args", [["hourly", "--verify-cache"], ["hourly", "--replay-run", "x"], ["daily", "--from", "2025-01-01"],
                                 ["all", "--source-lake", "x"], ["audit", "--symbols", "BTC"],
                                 ["replay-from-raw", "--replay-run", "x", "--to", "2025-01-01"],
                                 ["backfill", "--dataset", "binance_1d", "--from", "2025-01-01T00:00Z",
                                  "--to", "2025-01-02T01:00Z"]])
def test_cli_rejects_mixed_modes_before_connect(args, monkeypatch):
    from src.ingestion import cli
    monkeypatch.setattr(cli, "connect", lambda *a: pytest.fail("must validate before connecting"))
    with pytest.raises(SystemExit) as exc:
        cli.main(args)
    assert exc.value.code == 2


def test_audit_fails_for_absent_and_empty_lake(tmp_path):
    from src.ingestion.cli import main
    assert main(["audit", "--lake-uri", str(tmp_path / "missing")]) == 2
    (tmp_path / "bronze/binance_ohlcv_1h").mkdir(parents=True)
    assert main(["audit", "--lake-uri", str(tmp_path)]) == 2


def test_retry_and_conflict_preserve_existing_price_and_watermark(tmp_path):
    import gzip
    import pyarrow.parquet as pq

    cfg, state = config(tmp_path), MemoryState()
    end = datetime(1970, 1, 3, 2, tzinfo=UTC)
    with fixture_client([], "99") as client:
        run(cfg, state, "hourly", end, client=client)
    marks = state.marks.copy()
    attempts = []
    with fixture_client([]) as source:
        def handle(request):
            if request.url.path.endswith("klines"):
                attempts.append(request.url)
                if len(attempts) == 1:
                    return httpx.Response(429, headers={"Retry-After": "0"}, json={})
                rows = source.send(request).json()
                other = rows[0].copy()
                other[2] = other[4] = "105"
                return httpx.Response(200, json=[other, *rows])
            return httpx.Response(200, content=source.send(request).content)
        with httpx.Client(transport=httpx.MockTransport(handle)) as client:
            report = run(cfg, state, "hourly", datetime(1970, 1, 3, 3, tzinfo=UTC), client=client)
    assert len(attempts) == 2 and report["raw_checksums_verified"] == 3
    assert report["status"] == "partial" and state.marks == marks
    task = report["tasks"][0]
    assert task["rows_written"] == 4 and task["profile"]["quarantined_rows"] == 2
    rejected = gzip.decompress(next((tmp_path / "_quarantine").rglob("*.jsonl.gz")).read_bytes())
    assert sorted(json.loads(line)["raw"][4] for line in rejected.splitlines()) == ["100", "105"]
    rows = [row for path in tmp_path.rglob("*.parquet") for row in pq.ParquetFile(path).read().to_pylist()]
    assert {row["bar_ts"].hour: row["close"] for row in rows} == {20: 99, 21: 99, 22: 99, 23: 100, 0: 100, 1: 100, 2: 100}


def test_cached_audit_never_hides_a_bad_partition_or_advances_state(tmp_path):
    import shutil
    from src.ingestion.cli import main
    cfg = config(tmp_path)
    with fixture_client([]) as client:
        first = run(cfg, MemoryState(), "hourly", datetime(1970, 1, 3, 2, tzinfo=UTC), client=client)
    archive = Path(first["archive"])
    cache = tmp_path / ".bronze-audit-v1.json"
    cache.write_text("corrupt")
    rebuilt = run(cfg, MemoryState(), "replay-from-raw", replay_run=archive)
    assert rebuilt["audit"] == first["audit"] and rebuilt["audit_stats"]["scanned_partitions"] == 2
    path = next(tmp_path.rglob("*.parquet"))
    wrong = path.parents[1] / "dt=1970-01-07"
    wrong.mkdir()
    shutil.copyfile(path, wrong / path.name)
    state = MemoryState()
    damaged = run(cfg, state, "replay-from-raw", replay_run=archive)
    assert damaged["status"] == "partial" and not state.marks
    assert damaged["audit"]["binance_ohlcv_1h"]["wrong_partitions"] > 0
    assert main(["audit", "--lake-uri", str(tmp_path)]) == 2


def test_freshness_compares_closed_bars_and_receipt_dates():
    from src.ingestion.audit import freshness
    latest = {"binance_ohlcv_1h": {"BTC": "2026-12-12T09:00:00+00:00"},
              "okx_ohlcv_1d": {"BTC": "2026-12-11T00:00:00+00:00"},
              "defillama_daily": {"BTC": "2026-12-12T00:00:00+00:00"}}
    now = datetime(2026, 12, 13, 10, 35, tzinfo=UTC)
    result = freshness(latest, now)
    assert [item["BTC"]["lag_intervals"] for item in result.values()] == [24, 1, 1]


@pytest.mark.parametrize("label,url", [
    ("binance/BTCUSDT/1h/0", "https://data-api.binance.vision/api/v3/klines?symbol=ETHUSDT&interval=1h&timeZone=0"),
    ("okx/BTC-USDT/1d/0", "https://www.okx.com/api/v5/market/history-candles?instId=BTC-USDT&bar=1D"),
    ("defillama/fees", "https://api.llama.fi/overview/fees?dataType=dailyRevenue"),
])
def test_matching_envelope_still_requires_the_expected_instrument_and_endpoint(label, url):
    from src.ingestion.batch_runner import check_source
    with pytest.raises(ValueError, match="provenance"):
        check_source(label, url)


def test_metadata_only_refresh_checks_changed_partition_but_price_change_rebuilds_dataset(tmp_path):
    from src.ingestion.audit import audit_lake
    cfg, state = config(tmp_path), MemoryState()
    end = datetime(1970, 1, 3, 6, tzinfo=UTC)
    cfg.values["windows"]["hourly_init_hours"] = 8
    with fixture_client([]) as client:
        first = run(cfg, state, "hourly", end, client=client)
        refresh = run(cfg, state, "hourly", end, client=client)
    assert first["audit"] == refresh["audit"] == audit_lake(tmp_path)
    assert refresh["tasks"][0]["merge_counts"]["metadata_refreshed"] == 4
    assert refresh["audit_stats"]["reused_partitions"] == 1
    assert refresh["audit_stats"]["scanned_partitions"] == 1
    with fixture_client([], "101") as client:
        changed = run(cfg, state, "hourly", end, client=client)
    assert changed["audit"] != first["audit"]
    assert changed["audit"] == audit_lake(tmp_path)
    assert changed["tasks"][0]["merge_counts"]["changed"] == 4
    assert changed["audit_stats"]["scanned_partitions"] == 2


def test_missing_snapshot_requires_all_previously_audited_symbols(tmp_path):
    cfg = PipelineConfig.load("BTC,ETH", str(tmp_path))
    state = MemoryState()
    with fixture_client([]) as client:
        first = run(cfg, state, "defillama", client=client)
        assert first["audit"]["defillama_daily"]["symbols"] == {"BTC": 1, "ETH": 1}
        part = next((tmp_path / "bronze/defillama_daily").rglob("part-0.parquet"))
        part.rename(tmp_path / "parked")
        marks = state.marks.copy()
        with pytest.raises(ValueError, match="Missing audited"):
            run(config(tmp_path), state, "defillama", client=client)
        assert not part.exists() and state.marks == marks
        replay = run(cfg, state, "replay-from-raw", replay_run=Path(first["archive"]))
        assert replay["audit"] == first["audit"] and replay["source_api_requests"] == 0


def test_daily_skips_same_utc_day_defillama_unless_forced_or_partition_missing(tmp_path):
    from src.ingestion.cli import main

    cfg, state = config(tmp_path), MemoryState()
    end = datetime(1970, 1, 3, tzinfo=UTC)
    today_str = datetime.now(UTC).date().isoformat()

    # 1. First daily run fetches DefiLlama 4 bulk endpoints and commits today's snapshot.
    calls_first = []
    with fixture_client(calls_first) as client:
        first = run(cfg, state, "daily", end, client=client)
    assert first["status"] == "completed"
    assert first["fundamentals_skipped_same_utc_day"] is None
    assert sum("api.llama.fi" in u for u in calls_first) == 4
    defi_part = tmp_path / f"bronze/defillama_daily/dt={today_str}/part-0.parquet"
    assert defi_part.is_file()
    first_defi_audit = first["audit"]["defillama_daily"]

    # 2. Second daily run on the same UTC day skips api.llama.fi completely (0 requests),
    # preserves today's Bronze snapshot, and replays deterministically offline.
    calls_second = []
    with fixture_client(calls_second) as client:
        second = run(cfg, state, "daily", end, client=client)
    assert second["status"] == "completed"
    assert second["fundamentals_skipped_same_utc_day"] == today_str
    assert sum("api.llama.fi" in u for u in calls_second) == 0
    assert second["audit"]["defillama_daily"] == first_defi_audit

    replay_target = replace(cfg, lake_root=tmp_path / "replay_daily_skip")
    replayed = run(
        replay_target,
        MemoryState(),
        job="replay-from-raw",
        replay_run=Path(second["archive"]),
        source_root=cfg.lake_root,
    )
    assert replayed["status"] == "completed" and replayed["source_api_requests"] == 0

    # 3. Explicit force_fundamentals=True re-fetches all 4 DefiLlama bulk endpoints.
    calls_forced = []
    with fixture_client(calls_forced) as client:
        forced = run(cfg, state, "daily", end, client=client, force_fundamentals=True)
    assert forced["status"] == "completed"
    assert forced["fundamentals_skipped_same_utc_day"] is None
    assert sum("api.llama.fi" in u for u in calls_forced) == 4

    # A watermark and an existing but partial partition do not prove coverage.
    import pyarrow.parquet as pq

    snapshot = pq.ParquetFile(defi_part).read()
    pq.write_table(snapshot.slice(1), defi_part)
    assert make_context(cfg, state, "daily", end)["include_fundamentals"]

    # 4. Guardrail: if Bronze partition file is missing despite watermark, do NOT skip!
    defi_part.unlink()
    calls_healed = []
    with fixture_client(calls_healed) as client:
        healed = run(cfg, state, "daily", end, client=client)
    assert healed["status"] == "completed"
    assert healed["fundamentals_skipped_same_utc_day"] is None
    assert sum("api.llama.fi" in u for u in calls_healed) == 4
    assert defi_part.is_file()

    # 5. CLI rejects --force-fundamentals on non-fundamental jobs.
    with pytest.raises(SystemExit) as exc:
        main(["hourly", "--force-fundamentals"])
    assert exc.value.code == 2
