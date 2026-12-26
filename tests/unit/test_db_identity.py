from unittest.mock import MagicMock

import pytest

import db


@pytest.fixture
def warehouse(monkeypatch):
    for key, value in {
        "PGHOST": "127.0.0.1",
        "PGPORT": "5432",
        "PGDATABASE": "crypto_quant_dev",
        "PGUSER": "crypto_quant_owner",
        "PGPASSWORD": "unit-fixture-only",
    }.items():
        monkeypatch.setenv(key, value)
    # The test always uses its fixture environment, including on a platform host.
    monkeypatch.setattr(db.Path, "is_file", lambda path: False)
    connector = MagicMock()
    monkeypatch.setattr(db.psycopg, "connect", connector)
    return connector


@pytest.mark.parametrize(
    ("key", "value"),
    [("PGDATABASE", "airflow_meta"), ("PGUSER", "postgres")],
)
def test_wrong_target_rejected_before_connect(warehouse, monkeypatch, key, value):
    monkeypatch.setenv(key, value)
    with pytest.raises(RuntimeError, match="Unexpected project database or role"):
        db.connect("owner")
    warehouse.assert_not_called()


@pytest.mark.parametrize(
    "identity",
    [
        ("crypto_quant_dev", "crypto_quant_owner", True),
        ("other_project", "crypto_quant_owner", False),
        ("crypto_quant_dev", "postgres", False),
    ],
)
def test_unexpected_identity_closes_connection(warehouse, identity):
    connection = warehouse.return_value
    connection.execute.return_value.fetchone.return_value = identity
    with pytest.raises(RuntimeError, match="Warehouse identity check failed"):
        db.connect("owner")
    connection.close.assert_called_once()


def test_expected_identity_returns_connection(warehouse):
    connection = warehouse.return_value
    connection.execute.return_value.fetchone.return_value = (
        "crypto_quant_dev", "crypto_quant_owner", False
    )
    assert db.connect("owner") is connection
    connection.close.assert_not_called()


def test_reader_role_loads_reader_env_never_owner(monkeypatch):
    seen_paths = []

    def fake_is_file(path):
        seen_paths.append(path.as_posix())
        return path.as_posix() == "/run/crypto/reader.env"

    def fake_read_text(path):
        assert path.as_posix() == "/run/crypto/reader.env"
        return "\n".join(
            [
                "PGHOST=warehouse-laplaptech",
                "PGPORT=5432",
                "PGDATABASE=crypto_quant_dev",
                "PGUSER=crypto_quant_reader",
                "PGPASSWORD=reader-fixture",
            ]
        )

    for key in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(db.Path, "is_file", fake_is_file)
    monkeypatch.setattr(db.Path, "read_text", fake_read_text)
    connector = MagicMock()
    connector.return_value.execute.return_value.fetchone.return_value = (
        "crypto_quant_dev", "crypto_quant_reader", False
    )
    monkeypatch.setattr(db.psycopg, "connect", connector)

    assert db.connect("reader") is connector.return_value
    assert seen_paths == ["/run/crypto/reader.env"]


def test_unknown_role_rejected():
    with pytest.raises(RuntimeError, match="Unexpected project database or role"):
        db.connect("admin")
