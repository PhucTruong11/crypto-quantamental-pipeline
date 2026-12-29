import json
from types import SimpleNamespace

import pytest

from src.ingestion.batch_runner import run
from src.ingestion.claim_check import READY, reference, send


def test_reference_binds_whole_archive(tmp_path):
    folder = tmp_path / ".runs" / "batch"
    folder.mkdir(parents=True)
    context = {"job": "hourly", "windows": {"1h": [0, 3600000]}, "universe_version": "uv1"}
    (folder / "context.json").write_text(json.dumps(context))
    (folder / "source-report.json").write_text("{}")
    manifest = folder / "manifest.jsonl"
    manifest.write_text('{"url":"private","body_sha256":"hash"}')
    event = reference(tmp_path, folder, "lake")
    assert event == reference(tmp_path, folder, "lake")
    assert "private" not in json.dumps(event)
    assert event["object_key"] == ".runs/batch/manifest.jsonl"
    assert event["event_id"] != reference(tmp_path, folder, "other")["event_id"]
    manifest.write_text("{}")
    assert event["event_id"] != reference(tmp_path, folder, "lake")["event_id"]
    with pytest.raises(ValueError, match="local"):
        reference(tmp_path.parent, folder, "lake")
    manifest.write_text("")
    with pytest.raises(ValueError, match="nonempty"):
        reference(tmp_path, folder, "lake")


def test_refuse_live_lake_or_unscoped_state(tmp_path):
    cfg = SimpleNamespace(lake_root=tmp_path)
    (tmp_path / ".lake-id").write_text("live")
    with pytest.raises(ValueError, match="isolated"):
        run(cfg, SimpleNamespace(prefix="p5_test"), job="hourly", claim_check=True)
    with pytest.raises(ValueError, match="prefix"):
        run(cfg, SimpleNamespace(prefix=""), job="daily", claim_check=True)
    assert not (tmp_path / ".p5-scope").exists()


@pytest.mark.parametrize("error,remaining,offset", [(None, 1, 27), ("failed", 0, 27), (None, 0, -1),
                                                  (None, 0, None), (None, 0, 0), (None, 0, 27)])
def test_broker_ack_required(error, remaining, offset):
    def produce(topic, key, value, partition, on_delivery):
        assert topic == READY and partition == 0 and key == "id"
        on_delivery(error, SimpleNamespace(offset=lambda: offset))

    producer = SimpleNamespace(produce=produce, flush=lambda timeout: remaining)
    event = {"event_id": "id"}
    if error or remaining or offset is None or offset < 0:
        with pytest.raises(RuntimeError, match="ACK"):
            send(producer, READY, event)
    else:
        assert send(producer, READY, event) == offset
