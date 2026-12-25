"""Exercise the HTTP boundary without a warehouse or a local dashboard export."""
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from dashboard import data
from infra.runtime import db
from web.backend import main


@pytest.fixture
def snapshot():
    return {
        **{key: [] for key in data.QUERIES},
        "assets": [{"symbol": "BTC", "day": "2026-12-23", "snapshot": "2026-12-20"}],
        "bars": [{"symbol": "BTC", "day": "2026-12-23", "close": 100, "volume": 10000,
                  "open": 99, "high": 103, "low": 98, "okx": None, "buy": 0.5}],
        "defi": [{"symbol": "BTC", "day": "2026-12-24", "tvl": None, "fees": 0}],
        "sectors": [{"sector": "Layer1", "day": "2026-12-23", "asset_count": 1}],
        "quality": [{"last_day": "2026-12-23"}],
        "flow": [{"symbol": "BTC", "bar_ts": "2026-12-23T23:00:00+00:00", "net": 0}],
    }


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.delenv("DASHBOARD_SOURCE", raising=False)
    monkeypatch.setenv("DASHBOARD_PREVIEW_DIR", str(tmp_path))
    monkeypatch.setattr(db, "connect", MagicMock(side_effect=RuntimeError("private connection")))
    monkeypatch.setattr(main, "_cache", None)
    with TestClient(main.app) as client:
        yield client


def test_preview_switches_releases_even_on_the_same_day(client, monkeypatch, tmp_path, snapshot):
    monkeypatch.setenv("DASHBOARD_SOURCE", "preview")
    for version, price in [("first", 100), ("second", 101)]:
        snapshot["bars"][0]["close"] = price
        folder = tmp_path / version
        folder.mkdir()
        for key, rows in snapshot.items():
            pq.write_table(pa.Table.from_pylist(rows), folder / f"{key}.parquet")
        (tmp_path / "current").write_text(version, encoding="utf-8")
        response = client.get("/api/dashboard", headers={"Accept-Encoding": "gzip"})
        assert response.status_code == 200
        assert response.headers["content-encoding"] == "gzip"
        assert response.json() == {**snapshot, "preview": True, "release": "2026-12-23"}
        plain = client.get("/api/dashboard", headers={"Accept-Encoding": "identity"})
        assert "content-encoding" not in plain.headers and plain.json() == response.json()
    db.connect.assert_not_called()


def test_reader_cache_and_retry(client, monkeypatch, snapshot):
    db.connect.side_effect = None
    read = MagicMock(side_effect=[snapshot, {}, snapshot])
    monkeypatch.setattr(data, "read_serving", read)
    monkeypatch.setattr(main, "monotonic", lambda: 0)
    for _ in range(2):
        assert client.get("/api/dashboard").json() == {
            **snapshot, "preview": False, "release": "2026-12-23"
        }
    db.connect.assert_called_once_with("reader")
    monkeypatch.setattr(main, "monotonic", lambda: 61)
    assert client.get("/api/dashboard").status_code == 503
    assert client.get("/api/dashboard").status_code == 200


def test_health_and_unavailable_serving(client, monkeypatch):
    preview = MagicMock()
    monkeypatch.setattr(data, "read_preview", preview)
    assert client.get("/api/health").json() == {"status": "ok"}
    db.connect.assert_not_called()
    response = client.get("/api/dashboard")
    assert response.status_code == 503 and "private" not in response.text
    db.connect.assert_called_once_with("reader")
    preview.assert_not_called()


@pytest.mark.parametrize("source", ["preview", "unknown"])
def test_invalid_source_or_unsafe_pointer(client, monkeypatch, tmp_path, source):
    monkeypatch.setenv("DASHBOARD_SOURCE", source)
    (tmp_path / "current").write_text("../outside", encoding="utf-8")
    preview = MagicMock()
    monkeypatch.setattr(data, "read_preview", preview)
    response = client.get("/api/dashboard")
    assert response.status_code == 503 and "outside" not in response.text
    preview.assert_not_called()
    db.connect.assert_not_called()


def test_invalid_snapshot_rejected(client, monkeypatch, snapshot):
    snapshot["bars"] *= 2
    db.connect.side_effect = None
    monkeypatch.setattr(data, "read_serving", lambda _: snapshot)
    assert client.get("/api/dashboard").status_code == 503
