import csv
import json

import httpx
import pytest

from scripts.export_api_review import export_review
from scripts.probe_market_apis import DAY, HOUR, Capture, json_text


def make_archive(folder):
    asset = {"symbol": "AAVE", "binance_symbol": "AAVEUSDT", "okx_inst_id": "AAVE-USDT",
             "chain_name": "", "tvl_slug": "aave", "fees_slug": "aave"}
    context = {"universe": [asset], "windows": {"1h": [0, HOUR], "1d": [0, DAY]}}
    metric = {"value": None, "status": "partial", "observed_partial_sum": "0",
              "sources": ["aave-v3", "aave-v2"], "missing_sources": ["aave-v2"]}
    report = {"assets": {"AAVE": {"fundamentals": {"tvl_usd": metric}}}}
    (folder / "run.json").write_text(json_text(context), encoding="utf-8")
    (folder / "report.json").write_text(json_text(report), encoding="utf-8")
    current = {"payload": None}
    with httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=current["payload"]))) as client:
        capture = Capture(folder, client, pause=0)
        for interval, step in [("1h", HOUR), ("1d", DAY)]:
            row = [0, *(["0.00000357"] * 4), "2", step - 1, "0.00000714", 3, "1", "0.00000357", "0"]
            # Feed a real Capture via a transport, preserving the same raw/archive boundary.
            current["payload"] = [row]
            capture.get(f"binance/AAVEUSDT/{interval}/0", "https://data-api.binance.vision/api/v3/klines")
        payloads = {
            "okx/AAVE-USDT/1d/0": {"code": "0", "data": [["0", *(["0.00000357"] * 4), "2", "0.00000714", "0.00000714", "1"]]},
            "defillama/protocols": [{"id": "1", "slug": "aave-v3", "parentProtocol": "parent#aave", "tvl": 0, "mcap": None, "category": "Lending", "chains": ["Ethereum"]},
                                    {"id": "2", "slug": "other", "tvl": 999}],
            "defillama/chains": [{"name": "Ethereum", "tvl": 999}],
            "defillama/fees": {"protocols": [{"id": "1", "slug": "aave-v3", "parentProtocol": "parent#aave", "total24h": 0, "total7d": None, "total30d": 2}]},
            "defillama/revenue": {"protocols": [{"id": "1", "slug": "aave-v3", "parentProtocol": "parent#aave", "total24h": None}]},
        }
        for label, payload in payloads.items():
            current["payload"] = payload
            capture.get(label, "https://example.test/data")


def test_export_preserves_full_orderflow_and_scopes_bulk_rows(tmp_path):
    make_archive(tmp_path)
    summary = export_review(tmp_path)
    assert summary["symbols"] == ["AAVE"]
    assert summary["rows"]["binance_1h.csv"] == 1
    with (tmp_path / "review/binance_1h.csv").open(encoding="utf-8-sig", newline="") as handle:
        row = next(csv.DictReader(handle))
    assert row["close"] == "0.00000357"
    assert row["number_of_trades"] == "3"
    assert row["taker_buy_quote_volume"] == "0.00000357"
    assert row["body_sha256"]
    with (tmp_path / "review/defillama_protocols.csv").open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert [r["slug"] for r in rows] == ["aave-v3"]
    assert rows[0]["mcap"] == ""
    assert rows[0]["category"] == "Lending"
    assert summary["rows"]["defillama_chains.csv"] == 0
    with (tmp_path / "review/defillama_metrics.csv").open(encoding="utf-8-sig", newline="") as handle:
        metric = next(csv.DictReader(handle))
    assert metric["value"] == ""
    assert metric["observed_partial_sum"] == "0"
    assert metric["received_at"]
    assert metric["body_sha256"]


def test_export_checks_checksum_and_refuses_overwrite(tmp_path):
    make_archive(tmp_path)
    export_review(tmp_path)
    with pytest.raises(FileExistsError):
        export_review(tmp_path)
    other = tmp_path / "tampered"
    other.mkdir()
    make_archive(other)
    record = json.loads((other / "manifest.jsonl").read_text().splitlines()[0])
    (other / record["file"]).write_bytes(b"broken gzip")
    with pytest.raises((ValueError, OSError)):
        export_review(other)
