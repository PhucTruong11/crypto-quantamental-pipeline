import gzip
import hashlib
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.common.config import PipelineConfig, identifier, lake_path
from src.common.lake_writer import LocalLakeWriter, atomic_write
from src.common.lock import project_write_lock
from src.common.rate_limit import TokenBucket


def test_config_and_storage_boundaries():
    assert len(PipelineConfig.load().universe) == 50
    assert [a["symbol"] for a in PipelineConfig.load("BTC").universe] == ["BTC"]
    with pytest.raises(ValueError):
        PipelineConfig.load("UNKNOWN")
    with pytest.raises(ValueError):
        identifier('x;DROP')
    with pytest.raises(ValueError):
        lake_path("s3://not-implemented")
    with pytest.raises(ValueError):
        TokenBucket().acquire(21)


def test_raw_exact_bytes_tamper_and_writer_lock(tmp_path):
    writer = LocalLakeWriter(tmp_path)
    body = b'{ "value": 0.0000043171 }'
    meta = {"received_at": "2026-12-05T00:00:00Z", "file": "raw/a.json.gz",
            "body_sha256": hashlib.sha256(body).hexdigest()}
    with project_write_lock(tmp_path):
        path = tmp_path / writer.raw("okx", "candles", body, meta)
        with pytest.raises(OSError):
            with project_write_lock(tmp_path):
                pass
    assert writer.read_raw(path) == (meta, body)
    record = json.loads(gzip.decompress(path.read_bytes()))
    record["body_b64"] = "e30="
    path.write_bytes(gzip.compress(json.dumps(record).encode()))
    with pytest.raises(ValueError, match="checksum"):
        writer.read_raw(path)
    with project_write_lock(tmp_path):
        pass


def test_bronze_exact_decimal_and_old_replay_cannot_overwrite(tmp_path):
    writer = LocalLakeWriter(tmp_path)
    schema = pa.schema([("symbol", pa.string()), ("price", pa.decimal128(38, 18)),
                        ("_ingested_at", pa.timestamp("us", tz="UTC"))])
    now = datetime(2026, 12, 5, tzinfo=UTC)
    row = {"symbol": "PEPE", "price": Decimal("0.0000043171"), "_ingested_at": now}
    assert writer.merge("test", "2026-12-05", [row], schema, ("symbol",))["inserted"] == 1
    assert writer.merge("test", "2026-12-05", [row], schema, ("symbol",))["changed"] == 0
    old = row | {"price": Decimal("9"), "_ingested_at": now - timedelta(days=1)}
    assert writer.merge("test", "2026-12-05", [old], schema, ("symbol",))["changed"] == 0
    path = tmp_path / "bronze/test/dt=2026-12-05/part-0.parquet"
    assert pq.ParquetFile(path).read().to_pylist()[0]["price"] == row["price"]
    newest = row | {"_ingested_at": now + timedelta(days=2)}
    writer.merge("test", "2026-12-05", [newest], schema, ("symbol",))
    middle = row | {"price": Decimal("2"), "_ingested_at": now + timedelta(days=1)}
    writer.merge("test", "2026-12-05", [middle], schema, ("symbol",))
    assert pq.ParquetFile(path).read().to_pylist()[0]["price"] == row["price"]


def test_failure_before_replace_preserves_previous_file(tmp_path, monkeypatch):
    path = tmp_path / "data"
    atomic_write(path, b"previous")
    def fail(*args):
        raise OSError("injected replace failure")
    monkeypatch.setattr("src.common.lake_writer.os.replace", fail)
    with pytest.raises(OSError):
        atomic_write(path, b"incomplete")
    assert path.read_bytes() == b"previous"
    assert not list(tmp_path.glob(".writing-*"))
