"""Bounded P5 handoff. The caller holds both ingestion writer locks."""
import hashlib
import json
import os

from src.common.lake_writer import json_bytes
from src.ingestion.batch_runner import InjectedFault, RawReplayCapture, publish

READY = "raw.ready.v1"
DLQ = "raw.dlq.v1"


def reference(root, folder, lake_id):
    if folder.parent != root / ".runs" or folder.resolve() != folder:
        raise ValueError("Expected a local .runs archive")
    files = {}
    for name in ("context.json", "source-report.json", "manifest.jsonl"):
        path = folder / name
        if path.is_symlink():
            raise ValueError("Unexpected archive link")
        files[name] = path.read_bytes()
    context = json.loads(files["context.json"])
    if context["job"] not in {"hourly", "daily"} or not files["manifest.jsonl"].strip():
        raise ValueError("Expected a nonempty Hourly or Daily archive")
    event = {"version": 1, "lake_id": lake_id, "job": context["job"],
             "object_key": f".runs/{folder.name}/manifest.jsonl",
             "windows": context["windows"], "universe_version": context["universe_version"],
             "sha256": {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}}
    event["event_id"] = hashlib.sha256(json_bytes(event)).hexdigest()
    return event


def prepare(state, archive_id):
    table = state.table("raw_outbox")
    state.connection.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
        archive_id text PRIMARY KEY, event jsonb NOT NULL, report jsonb,
        sent_offset bigint, committed boolean NOT NULL DEFAULT false,
        created_at timestamptz NOT NULL DEFAULT now())""")
    pending = state.connection.execute(f"SELECT archive_id FROM {table} WHERE NOT committed").fetchone()
    if pending and pending[0] != archive_id:
        raise RuntimeError(f"Replay pending Raw archive first: {pending[0]}")


def send(producer, topic, event):
    delivered = []
    producer.produce(topic, key=event["event_id"], value=json_bytes(event), partition=0,
                     on_delivery=lambda err, msg: delivered.append((err, msg)))
    if producer.flush(12) or not delivered or delivered[0][0] is not None:
        raise RuntimeError(f"No delivery ACK for {topic}")
    offset = delivered[0][1].offset()
    if offset is None or offset < 0:
        raise RuntimeError(f"Invalid ACK offset for {topic}")
    return offset


def handoff(cfg, state, folder, root, run_id, fault):
    from confluent_kafka import Consumer, Producer, TopicPartition

    lake_id = (cfg.lake_root / ".lake-id").read_text().strip()
    event = reference(root, folder, lake_id)
    db, table = state.connection, state.table("raw_outbox")
    with db.transaction():
        db.execute(f"INSERT INTO {table} (archive_id,event) VALUES (%s,%s::jsonb) ON CONFLICT DO NOTHING",
                   (folder.name, json.dumps(event)))
        stored, report, done = db.execute(
            f"SELECT event,report,committed FROM {table} WHERE archive_id=%s", (folder.name,)).fetchone()
        if stored != event:
            raise ValueError("Raw archive identity conflict")
        db.execute(f"UPDATE {state.table('pipeline_run_log')} SET report=%s::jsonb WHERE run_id=%s",
                   (json.dumps({"claim_check": event["event_id"]}), run_id))
    if done:
        return report | {"run_id": run_id, "duplicate": True}

    config = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "allow.auto.create.topics": False}
    producer = Producer({**config, "enable.idempotence": True, "acks": "all", "message.timeout.ms": 10000})
    offset = send(producer, READY, event)
    db.execute(f"UPDATE {table} SET sent_offset=%s WHERE archive_id=%s", (offset, folder.name))
    consumer = Consumer({**config, "group.id": f"p5-{lake_id}", "enable.auto.commit": False,
                         "enable.auto.offset.store": False, "auto.offset.reset": "error"})
    try:
        # One pending archive per lake. Retry sends the same ID, even after retention.
        consumer.assign([TopicPartition(READY, 0, offset)])
        msg = consumer.poll(12)
        if msg is None or msg.error() or msg.offset() != offset:
            raise RuntimeError("Cannot read acknowledged Raw reference")
        try:
            if msg.key() != event["event_id"].encode() or msg.value() != json_bytes(stored):
                raise ValueError("Unexpected Kafka reference")
            if report is None:
                context = json.loads((folder / "context.json").read_bytes())
                source = json.loads((folder / "source-report.json").read_bytes())
                archive = RawReplayCapture(folder, root, context["universe_version"])
                if reference(root, folder, lake_id) != stored:
                    raise ValueError("Raw archive changed after enqueue")
                with db.transaction():
                    report = publish(cfg, state, archive, context, source, run_id, fault)
                    if report["status"] != "completed":
                        raise ValueError("Incomplete Bronze batch")
                    report["claim_check"] = event["event_id"]
                    db.execute(f"UPDATE {table} SET report=%s::jsonb WHERE archive_id=%s",
                               (json.dumps(report, default=str), folder.name))
        except (ValueError, OSError, KeyError, TypeError, EOFError) as exc:
            send(producer, DLQ, {"version": 1, "event_id": event["event_id"],
                                 "offset": offset, "reason": type(exc).__name__})
            raise
        if fault == "after_state":
            raise InjectedFault("after_state")
        offsets = consumer.commit(message=msg, asynchronous=False)
        if not offsets or any(p.error or p.offset != offset + 1 for p in offsets):
            raise RuntimeError("Offset commit failed")
        db.execute(f"UPDATE {table} SET committed=true WHERE archive_id=%s", (folder.name,))
        return report | {"run_id": run_id, "duplicate": report["run_id"] != run_id}
    finally:
        consumer.close()
