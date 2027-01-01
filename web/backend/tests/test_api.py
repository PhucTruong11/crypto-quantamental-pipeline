"""Exercise the HTTP boundary without a warehouse or a local dashboard export."""
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from dashboard import data
from infra.runtime import db
from web.backend import main
from web.backend.tests.preview import preview_data


@pytest.fixture
def snapshot():
    return preview_data()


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
    read = MagicMock(side_effect=[(None, snapshot), (None, {}), (None, snapshot)])
    monkeypatch.setattr(data, "read_versioned_serving", read)
    monkeypatch.setattr(main, "monotonic", lambda: 0)
    for _ in range(2):
        assert client.get("/api/dashboard").json() == {
            **snapshot, "preview": False, "release": "2026-12-23"
        }
    db.connect.assert_called_once_with("reader")
    monkeypatch.setattr(main, "monotonic", lambda: 61)
    assert client.get("/api/dashboard").status_code == 503
    assert client.get("/api/dashboard").status_code == 200


def test_recheck_snapshot_and_rollback(client, monkeypatch, snapshot):
    db.connect.side_effect = None
    clock = [0]
    monkeypatch.setattr(main, "monotonic", lambda: clock[0])
    rev = (("daily", "a", 1),)
    other = (("daily", "b", 2),)
    newer = {**snapshot, "bars": [{**snapshot["bars"][0], "close": 101}]}
    read = MagicMock(side_effect=[(rev, snapshot), (rev, None), (other, newer), (rev, snapshot)])
    monkeypatch.setattr(data, "read_versioned_serving", read)
    url = "/api/dashboard"
    first = client.get(url)
    tag = first.headers["etag"]
    for now in (10, 61):
        clock[0] = now
        check = client.get(url, headers={"If-None-Match": tag})
        assert check.status_code == 304 and not check.content
    assert read.call_count == 2 and read.call_args.args[1] == rev
    clock[0] = 122
    changed = client.get(url, headers={"If-None-Match": tag})
    assert changed.headers["etag"] != tag and changed.json()["bars"][0]["close"] == 101
    clock[0] = 183
    assert client.get(url, headers={"If-None-Match": changed.headers["etag"]}).json() == first.json()


def test_health_and_unavailable_serving(client, monkeypatch):
    preview = MagicMock()
    monkeypatch.setattr(data, "read_preview", preview)
    assert client.get("/api/health").json() == {"status": "ok"}
    db.connect.assert_not_called()
    response = client.get("/api/dashboard")
    assert response.status_code == 503 and "private" not in response.text
    db.connect.assert_called_once_with("reader")
    preview.assert_not_called()


def test_dashboard_metrics_are_bounded(client):
    path = "/api/dashboard?symbol=private"
    assert client.get(path).status_code == 503
    metrics = client.get("/metrics").text
    assert 'quant_dashboard_requests_total{status="503"}' in metrics
    assert 'quant_dashboard_seconds_bucket{le="+Inf"}' in metrics
    assert 'private' not in metrics


def test_reader_revalidates_all_scopes_and_unversioned_options():
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    tables = ["screener_score", "serving_releases", "pipeline_health"]
    active = [{"scope": s, "release_id": s, "published_seq": 1, "checksum_sha256": "x",
               "as_of_utc": "2026-12-29T04:00:00+00:00"}
              for s in ("daily", "ops", "hourly", "history")]
    queried = []

    def execute(sql):
        if "information_schema" in sql:
            cursor.__iter__.return_value = [{"table_name": name} for name in tables]
        elif "serving.serving_releases" in sql:
            assert "is_current" in sql
            return active
        elif sql.startswith("select"):
            queried.append(sql)
        return []

    cursor.execute.side_effect = execute
    previous, rows = data.read_versioned_serving(connection)
    assert previous and rows and queried
    assert rows["lineage"]["hourly"]["release_id"] == "hourly"
    assert "error_message" not in rows["lineage"]["hourly"]
    assert rows["cutoffs"]["hourly"] == "2026-12-29T04:00:00+00:00"
    queried.clear()
    assert data.read_versioned_serving(connection, previous) == (previous, None)
    assert not queried
    active[1]["published_seq"] += 1
    updated, rows = data.read_versioned_serving(connection, previous)
    assert updated != previous and rows and queried
    assert "hourly_bars" not in rows
    tables.append("fact_price_1h")
    updated, rows = data.read_versioned_serving(connection, updated)
    assert "hourly_bars" in rows and data.OPTIONAL["hourly_bars"] in queried
    tables.append("option_chain")
    assert data.read_versioned_serving(connection, updated)[0] is None
    assert data.OPTIONAL["options"] in queried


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
    monkeypatch.setattr(data, "read_versioned_serving", lambda *_: (None, snapshot))
    assert client.get("/api/dashboard").status_code == 503


def test_precompressed_gzip_cache_reused_across_warm_requests(client, monkeypatch, snapshot):
    import gzip

    db.connect.side_effect = None
    monkeypatch.setattr(data, "read_versioned_serving", MagicMock(return_value=(None, snapshot)))
    monkeypatch.setattr(main, "monotonic", lambda: 0)
    calls = 0
    real_compress = gzip.compress

    def spy_compress(payload, compresslevel=9, **kwargs):
        nonlocal calls
        calls += 1
        return real_compress(payload, compresslevel=compresslevel, **kwargs)

    monkeypatch.setattr(main.gzip, "compress", spy_compress)
    expected = {**snapshot, "preview": False, "release": "2026-12-23"}
    for _ in range(3):
        resp = client.get("/api/dashboard", headers={"Accept-Encoding": "gzip, deflate"})
        assert resp.status_code == 200
        assert resp.headers["content-encoding"] == "gzip"
        assert "Accept-Encoding" in resp.headers.get("vary", "")
        assert resp.headers["cache-control"] == "no-store"
        assert resp.json() == expected
    refused = client.get("/api/dashboard", headers={"Accept-Encoding": "gzip;q=0, identity;q=1"})
    assert "content-encoding" not in refused.headers
    assert refused.json() == expected
    plain = client.get("/api/dashboard", headers={"Accept-Encoding": "identity"})
    assert plain.status_code == 200
    assert "content-encoding" not in plain.headers
    assert "Accept-Encoding" in plain.headers.get("vary", "")
    assert plain.json() == expected
    assert calls == 1
    db.connect.assert_called_once_with("reader")


def test_atomic_dashboard_views(client, monkeypatch, snapshot):
    db.connect.side_effect = None
    old = dict(snapshot["bars"][0], day="2026-08-25")
    snapshot["bars"] = [old, dict(old, day="2026-08-26"), snapshot["bars"][0]]
    read = MagicMock(return_value=(("one",), snapshot))
    monkeypatch.setattr(data, "read_versioned_serving", read)
    full = client.get("/api/dashboard")
    url = "/api/dashboard?view=overview"
    result = client.get(url, headers={"If-None-Match": full.headers["etag"]})
    assert result.status_code == 200
    assert result.json()["bars"] == snapshot["bars"][1:]
    assert result.json()["price_start"] == old["day"]
    assert "flow" not in result.json()
    assert client.get(url, headers={"If-None-Match": result.headers["etag"]}).status_code == 304
    assert client.get("/api/dashboard").json()["bars"] == snapshot["bars"]
    assert client.get("/api/dashboard?view=unknown").status_code == 400
    assert read.call_count == 1
    monkeypatch.setattr(main, "monotonic", lambda: main._cache.expires + 1)
    read.return_value = (("two",), {**snapshot, "bars": [dict(snapshot["bars"][-1], close=123)]})
    assert client.get(url).json()["bars"][0]["close"] == 123
