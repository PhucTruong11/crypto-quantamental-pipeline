from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from src.ingestion.state_store import StateStore


def test_state_identifier_and_transaction_boundary():
    with pytest.raises(ValueError):
        StateStore(MagicMock(), 'x;drop')
    conn = MagicMock()
    store = StateStore(conn, "p1a_")
    store.record("run", "BTC", "binance_ohlcv_1h", "error", 0, {})
    assert conn.transaction.called
    assert len(conn.execute.call_args_list) == 1
    assert "ingestion_task_state" in conn.execute.call_args[0][0]
    conn.execute.reset_mock()
    store.record("run", "BTC", "binance_ohlcv_1h", "ok", 1, {}, datetime(2026, 12, 5, tzinfo=UTC))
    assert "GREATEST" in conn.execute.call_args_list[0][0][0]
    assert len(conn.execute.call_args_list) == 2
