"""Offline unit tests for P5-D Serving Outbox envelopes, Claim-Check Parquet bundles, and Kafka ACKs."""
from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from src.load import cli as load_cli
from src.load.outbox import (
    CLAIM_FORMAT,
    RELEASE_TOPIC,
    CorruptReleaseSnapshotError,
    ExpiredReleaseSnapshotError,
    MissingReleaseSnapshotError,
    build_release_event,
    consume_release_events,
    load_claim_check_bundle,
    prune_claim_check_bundles,
    send_kafka_event,
    verify_event_envelope,
    write_claim_check_bundle,
)
from src.load.wap import _default_release_id, extract_scope_payload
from tests.unit.test_serving_wap import seed_fixture_gold_duckdb


def test_selective_claim_policy(monkeypatch):
    from src.load.outbox import VALID_SCOPES, needs_bundle

    monkeypatch.delenv("SERVING_SELECTIVE_CLAIMS", raising=False)
    assert all(needs_bundle(s) for s in VALID_SCOPES)
    monkeypatch.setenv("SERVING_SELECTIVE_CLAIMS", "1")
    assert {s for s in VALID_SCOPES if needs_bundle(s)} == {"daily", "history"}


def test_selective_writer_requires_store_before_staging(monkeypatch):
    from src.load.wap import publish_scope, rollback_scope

    monkeypatch.setenv("SERVING_SELECTIVE_CLAIMS", "1")
    monkeypatch.delenv("SERVING_CLAIM_CHECK_DIR", raising=False)
    pg = MagicMock()
    with pytest.raises(ValueError, match="claim directory"):
        publish_scope(pg, "unused.duckdb", "daily")
    with pytest.raises(ValueError, match="claim directory"):
        rollback_scope(pg, "history")
    pg.execute.assert_not_called()


@pytest.mark.parametrize("scope", ["hourly", "daily", "history", "ops"])
def test_selective_consumer_never_accepts_envelope_only(scope, monkeypatch, tmp_path):
    from src.load.outbox import apply_release_event

    monkeypatch.setenv("SERVING_SELECTIVE_CLAIMS", "1")
    now = datetime.now(UTC)
    event = build_release_event(
        tx_id="selective", batch_scopes=[scope], scope=scope, scope_seq=1, action="PUBLISH",
        from_release_id=None, to_release_id=scope + "-1", as_of_utc=now, published_at_utc=now,
        source_hourly_release_id=None, checksum_sha256="a" * 64, row_counts={}, reason="fixture",
    )
    pg = MagicMock()
    pg.execute.return_value.fetchone.return_value = None
    error = "no claim_check" if scope in {"daily", "history"} else "already pruned"
    with pytest.raises(MissingReleaseSnapshotError, match=error):
        apply_release_event(pg, consumer_group="test", event=event, claim_root=tmp_path, verify_pg_release=False)


def test_claim_check_bundle_preserves_decimal_38_18_null_vs_zero_and_signed_revenue(tmp_path):
    # Two decimals that collapse to identical IEEE 754 float64 values AND >28-digit DECIMAL(38,18)
    # values (e.g. high-supply meme token volumes) must round-trip without InvalidOperation or loss.
    d1 = Decimal("12345678901234.000000000000000001")
    d2 = Decimal("12345678901234.000000000000000002")
    assert float(d1) == float(d2)

    db1, db2 = tmp_path / "g1.duckdb", tmp_path / "g2.duckdb"
    seed_fixture_gold_duckdb(db1, day=date(2026, 12, 24), btc_close=d1)
    seed_fixture_gold_duckdb(db2, day=date(2026, 12, 24), btc_close=d2)

    pay1 = extract_scope_payload(db1, "daily", as_of_utc="2026-12-25T00:00:00Z")
    pay2 = extract_scope_payload(db2, "daily", as_of_utc="2026-12-25T00:00:00Z")
    rid1, rid2 = _default_release_id(pay1), _default_release_id(pay2)

    claim_dir = tmp_path / "claims"
    now = datetime(2026, 12, 29, 6, 0, tzinfo=UTC)
    cc1 = write_claim_check_bundle(claim_dir, pay1, rid1, ttl_hours=48, now_utc=now)
    # Idempotent retry on identical release_id reuses deterministic manifest_sha256.
    cc1_retry = write_claim_check_bundle(
        claim_dir, pay1, rid1, ttl_hours=48, now_utc=now + timedelta(minutes=5)
    )
    assert cc1_retry == cc1
    cc2 = write_claim_check_bundle(claim_dir, pay2, rid2, ttl_hours=48, now_utc=now)
    assert cc1["format"] == CLAIM_FORMAT
    assert cc1["manifest_sha256"] != cc2["manifest_sha256"]

    ev1 = build_release_event(
        tx_id="tx-1",
        batch_scopes=["daily", "ops"],
        scope="daily",
        scope_seq=1,
        action="PUBLISH",
        from_release_id=None,
        to_release_id=rid1,
        as_of_utc=pay1.as_of_utc,
        published_at_utc=now,
        source_hourly_release_id="hourly-20261224T230000Z-111111111111",
        checksum_sha256=pay1.checksum_sha256,
        row_counts={k: t.row_count for k, t in pay1.tables.items()},
        reason="unit test",
        claim_check=cc1,
    )
    ev2 = build_release_event(
        tx_id="tx-2",
        batch_scopes=["daily"],
        scope="daily",
        scope_seq=2,
        action="PUBLISH",
        from_release_id=rid1,
        to_release_id=rid2,
        as_of_utc=pay2.as_of_utc,
        published_at_utc=now,
        source_hourly_release_id=None,
        checksum_sha256=pay2.checksum_sha256,
        row_counts={k: t.row_count for k, t in pay2.tables.items()},
        reason="unit test",
        claim_check=cc2,
    )

    # Ensure zero host paths, DB URLs, or table payloads leak into Kafka message JSON.
    raw_json = json.dumps(ev1)
    assert str(tmp_path) not in raw_json
    assert "postgresql://" not in raw_json
    assert ev1["claim_check"]["bundle_key"] == f"releases/daily/{rid1}/manifest.json"

    snap1 = load_claim_check_bundle(claim_dir, ev1, now_utc=now + timedelta(hours=1))
    snap2 = load_claim_check_bundle(claim_dir, ev2, now_utc=now + timedelta(hours=1))

    btc1 = [
        r for r in snap1.tables["fact_price_daily"].to_pylist() if r["symbol"] == "BTC"
    ][0]
    btc2 = [
        r for r in snap2.tables["fact_price_daily"].to_pylist() if r["symbol"] == "BTC"
    ][0]
    assert btc1["close"] == d1
    assert btc2["close"] == d2
    assert btc1["close"] != btc2["close"]

    # Signed negative L2 revenue and 0.0 vs None in 24-slot net_by_hour array preserved bit-for-bit.
    fund_rows = {
        r["symbol"]: r for r in snap1.tables["fact_protocol_fundamental"].to_pylist()
    }
    assert fund_rows["BTC"]["tvl_usd"] is None
    assert fund_rows["ZK"]["fees_24h_usd"] == Decimal("0")
    assert fund_rows["ZK"]["revenue_30d_usd"] == Decimal("-144.500000000000000000")

    flow_rows = {
        r["symbol"]: r for r in snap1.tables["feature_orderflow_daily"].to_pylist()
    }
    assert flow_rows["BTC"]["net_by_hour"][1] == 0.0
    assert flow_rows["ZK"]["net_by_hour"][0] is None
    assert flow_rows["ZK"]["net"] is None


def test_claim_check_tamper_traversal_and_ttl_expiry_refuse_fallback(tmp_path):
    db = tmp_path / "g.duckdb"
    seed_fixture_gold_duckdb(db, day=date(2026, 12, 24))
    pay = extract_scope_payload(db, "daily", as_of_utc="2026-12-25T00:00:00Z")
    rid = _default_release_id(pay)
    claim_dir = tmp_path / "claims"
    now = datetime(2026, 12, 29, 6, 0, tzinfo=UTC)
    cc = write_claim_check_bundle(claim_dir, pay, rid, ttl_hours=24, now_utc=now)

    ev = build_release_event(
        tx_id="tx-1",
        batch_scopes=["daily"],
        scope="daily",
        scope_seq=1,
        action="PUBLISH",
        from_release_id=None,
        to_release_id=rid,
        as_of_utc=pay.as_of_utc,
        published_at_utc=now,
        source_hourly_release_id=None,
        checksum_sha256=pay.checksum_sha256,
        row_counts={k: t.row_count for k, t in pay.tables.items()},
        reason="tamper test",
        claim_check=cc,
    )

    # 1. Envelope tamper caught by content-addressed event_id SHA-256.
    tampered_ev = dict(ev, scope_seq=99)
    with pytest.raises(CorruptReleaseSnapshotError, match="Event SHA-256 mismatch"):
        verify_event_envelope(tampered_ev)

    # 2. Path traversal in bundle_key rejected before touching outside files.
    bad_path_ev = build_release_event(
        tx_id="tx-1",
        batch_scopes=["daily"],
        scope="daily",
        scope_seq=1,
        action="PUBLISH",
        from_release_id=None,
        to_release_id=rid,
        as_of_utc=pay.as_of_utc,
        published_at_utc=now,
        source_hourly_release_id=None,
        checksum_sha256=pay.checksum_sha256,
        row_counts={k: t.row_count for k, t in pay.tables.items()},
        reason="traversal",
        claim_check={**cc, "bundle_key": "../../outside/manifest.json"},
    )
    with pytest.raises(CorruptReleaseSnapshotError, match="Unsafe Claim-Check path"):
        load_claim_check_bundle(claim_dir, bad_path_ev, now_utc=now)

    # 3. Expired TTL raises ExpiredReleaseSnapshotError (never falls back to newer release).
    with pytest.raises(ExpiredReleaseSnapshotError, match="refusing to substitute"):
        load_claim_check_bundle(claim_dir, ev, now_utc=now + timedelta(hours=25))

    # 4. 1-byte tamper inside Parquet file caught by file_sha256.
    pq_file = claim_dir / "releases" / "daily" / rid / "fact_price_daily.parquet"
    orig_bytes = pq_file.read_bytes()
    pq_file.write_bytes(orig_bytes[:-1] + bytes([orig_bytes[-1] ^ 0xFF]))
    with pytest.raises(CorruptReleaseSnapshotError, match="Parquet SHA-256 mismatch"):
        load_claim_check_bundle(claim_dir, ev, now_utc=now + timedelta(hours=1))
    pq_file.write_bytes(orig_bytes)

    # 5. Pruning honors protected_release_ids, then deletes once unpinned and past TTL.
    assert prune_claim_check_bundles(
        claim_dir, protected_release_ids={rid}, now_utc=now + timedelta(hours=30)
    ) == []
    assert prune_claim_check_bundles(
        claim_dir, protected_release_ids=set(), now_utc=now + timedelta(hours=30)
    ) == [rid]
    with pytest.raises(MissingReleaseSnapshotError, match="snapshot missing"):
        load_claim_check_bundle(claim_dir, ev, now_utc=now + timedelta(hours=1))


@pytest.mark.parametrize(
    "error,remaining,ack_part,offset,ok",
    [
        (None, 0, 1, 0, True),
        (None, 0, 3, 42, True),
        (None, 1, 1, 10, False),
        ("broker_down", 0, 1, 10, False),
        (None, 0, -1, 10, False),
        (None, 0, 1, -1, False),
        (None, 0, 1, None, False),
    ],
)
def test_send_kafka_event_requires_valid_delivery_ack(
    error, remaining, ack_part, offset, ok
):
    def produce(topic, key, value, on_delivery, partition=0):
        assert topic == RELEASE_TOPIC and key == b"daily" and partition == 1
        on_delivery(
            error,
            SimpleNamespace(partition=lambda: ack_part, offset=lambda: offset),
        )

    producer = SimpleNamespace(produce=produce, flush=lambda timeout: remaining)
    event = {"event_id": "e1", "scope": "daily"}
    if not ok:
        with pytest.raises(RuntimeError, match="ACK"):
            send_kafka_event(producer, RELEASE_TOPIC, key="daily", event=event, partition=1)
    else:
        assert send_kafka_event(
            producer, RELEASE_TOPIC, key="daily", event=event, partition=1
        ) == (ack_part, offset)


def test_cli_parser_supports_outbox_and_claim_check_commands():
    parser = load_cli.build_parser()
    pub = parser.parse_args(["publish", "--scope", "daily", "--claim-check-dir", "/tmp/claims"])
    assert pub.claim_check_dir == "/tmp/claims" and pub.claim_ttl_hours == 168

    rel = parser.parse_args(["outbox-relay", "--max-events", "10", "--single-partition"])
    assert rel.max_events == 10 and rel.single_partition is True

    con = parser.parse_args(["outbox-consume", "--group", "g1", "--require-claim-check"])
    assert con.group == "g1" and con.require_claim_check is True

    dlq = parser.parse_args([
        "outbox-dlq", "--group", "g1", "--event-id", "a" * 64, "--action", "skip", "--reason", "ops"
    ])
    assert dlq.action == "skip" and dlq.reason == "ops"


@pytest.mark.parametrize("bad", [b"{", b"[]", b"null", b"\xff", None])
def test_poison_record_cannot_reuse_previous_scope(monkeypatch, bad):
    from src.load import outbox

    client = MagicMock()
    records = []
    for i, value in enumerate((b'{"scope":"daily","event_id":"good","scope_seq":1}', bad)):
        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = value
        msg.key.return_value = b"daily" if i == 0 else b"hourly"
        msg.topic.return_value = RELEASE_TOPIC
        msg.partition.return_value = 1 - i
        msg.offset.return_value = i
        records.append(msg)
    client.poll.side_effect = records
    client.commit.side_effect = lambda message, **kw: [SimpleNamespace(offset=message.offset() + 1)]
    monkeypatch.setattr(outbox, "apply_release_event", lambda *a, **kw: {"status": "applied"})
    send = MagicMock(return_value=(0, 0))
    monkeypatch.setattr(outbox, "send_kafka_event", send)
    report = consume_release_events(MagicMock(), consumer_group="g", consumer=client,
                                    dlq_producer=MagicMock(), max_messages=2)
    notice = send.call_args.kwargs["event"]
    assert notice["scope"] == "unknown" and notice["event_id"] != "good"
    assert notice["source_record"] == {"topic": RELEASE_TOPIC, "partition": 0, "offset": 1}
    assert report["dlq"] == 1 and client.commit.call_count == 2
