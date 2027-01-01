from datetime import UTC, datetime, timedelta

import httpx
import pytest

from src.ingestion import deribit


def books(now):
    return {currency: [
        {"instrument_name": f"{currency}-15JAN35-48000-{side}",
         "creation_timestamp": int(now.timestamp() * 1000), "open_interest": 0, "mark_iv": 50}
        for side in ("P", "C")] for currency in ("BTC", "ETH")}


def test_invalid_and_late_books():
    slot = datetime(2026, 12, 31, 1, tzinfo=UTC)
    now = slot + timedelta(minutes=5)
    valid = books(now)
    assert len(deribit.validate_books(valid, slot, now)) == 4
    for invalid in [dict(valid, ETH=[]), dict(valid, BTC=valid["BTC"][:1]),
                    dict(valid, ETH=valid["ETH"] * 2), books(now + timedelta(minutes=1)),
                    books(now - timedelta(minutes=6)), books(slot - timedelta(seconds=1))]:
        with pytest.raises(ValueError):
            deribit.validate_books(invalid, slot, now)


def test_timeout_and_backfill_do_not_publish(monkeypatch, tmp_path):
    slot = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    calls = []

    def timeout():
        calls.append(1)
        raise httpx.ReadTimeout("timeout")

    monkeypatch.setattr(deribit, "fetch_books", timeout)
    monkeypatch.setattr(deribit, "connect", lambda role: pytest.fail("unexpected publish"))
    assert deribit.run(tmp_path, slot - deribit.HOUR) == "skip_noncurrent_slot"
    assert not calls
    assert deribit.run(tmp_path, slot) == "unavailable"
    assert calls == [1]
    assert not list((tmp_path / "deribit_options").iterdir())


def test_cli_surfaces_unavailable_for_airflow_retry(monkeypatch):
    argv = ["--slot", "2026-12-31T01:00:00Z"]
    monkeypatch.setattr(deribit, "run", lambda lake, slot: "unavailable")
    with pytest.raises(SystemExit) as error:
        deribit.main(argv)
    assert error.value.code == 1
    monkeypatch.setattr(deribit, "run", lambda lake, slot: "skip_noncurrent_slot")
    deribit.main(argv)


def test_hourly_lake_dbt_replay_and_retention(tmp_path, monkeypatch):
    slot = datetime(2026, 12, 31, 1, tzinfo=UTC)

    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return slot + timedelta(minutes=10)

    monkeypatch.setattr(deribit, "datetime", Clock)
    monkeypatch.setattr(deribit, "fetch_books", lambda: books(Clock.now(UTC)))
    rows = deribit.capture(tmp_path, slot)
    assert len(rows) == 4 and all(r[5:] == (0, 50, None) for r in rows)
    monkeypatch.setattr(deribit, "fetch_books", lambda: pytest.fail("refetch"))
    assert rows == deribit.capture(tmp_path, slot)
    folder = tmp_path / "2026123101"
    (folder / "raw.json.gz").write_bytes(b"bad")
    with pytest.raises(ValueError, match="Corrupt"):
        deribit.capture(tmp_path, slot)
    deribit.prune(tmp_path, slot + timedelta(days=90) - deribit.HOUR)
    assert folder.exists()
    deribit.prune(tmp_path, slot + timedelta(days=90))
    assert not folder.exists()
