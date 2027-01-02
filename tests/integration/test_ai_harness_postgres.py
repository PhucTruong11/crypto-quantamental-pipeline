"""Live PostgreSQL 16 integration tests for QuantVision AI Harness Serving reads and DEGRADED health.

Requires an isolated disposable PostgreSQL instance initialized with tests/ci/postgres.sql.
Activate via CRYPTO_QUANT_TEST_PGHOST (and optional CRYPTO_QUANT_TEST_PGPORT, default 5432).
"""
from __future__ import annotations

from datetime import UTC, datetime
import os
from pathlib import Path

import pytest
from psycopg.errors import InsufficientPrivilege

from infra.runtime.db import connect
from src.load.wap import ensure_serving_schema, publish_scope
from tests.unit.test_serving_wap import seed_fixture_gold_duckdb
from web.backend.harness import (
    CopilotRequest,
    QuantCopilotEngine,
    read_serving_harness_snapshot,
)

TEST_PGHOST = os.environ.get("CRYPTO_QUANT_TEST_PGHOST", "")
TEST_PGPORT = os.environ.get("CRYPTO_QUANT_TEST_PGPORT", "5432")
TEST_OWNER_PW = os.environ.get("CRYPTO_QUANT_TEST_OWNER_PASSWORD", "ci-owner-only")
TEST_READER_PW = os.environ.get("CRYPTO_QUANT_TEST_READER_PASSWORD", "ci-reader-only")

pytestmark = pytest.mark.skipif(
    not TEST_PGHOST,
    reason="Set CRYPTO_QUANT_TEST_PGHOST to run live disposable PostgreSQL 16 AI Harness tests.",
)


def _open_role(monkeypatch, role: str):
    monkeypatch.setenv("PGHOST", TEST_PGHOST)
    monkeypatch.setenv("PGPORT", TEST_PGPORT)
    monkeypatch.setenv("PGDATABASE", "crypto_quant_dev")
    monkeypatch.setenv("PGUSER", f"crypto_quant_{role}")
    monkeypatch.setenv("PGPASSWORD", TEST_OWNER_PW if role == "owner" else TEST_READER_PW)
    return connect(role)


def test_ai_harness_reads_real_pg16_serving_with_six_factor_ranks_and_degraded_health(
    monkeypatch, tmp_path: Path
):
    """Verify full 6-factor rank_* attribution, sector rankings, DEGRADED flag, and reader isolation on PG16."""
    gold_db = tmp_path / "gold.duckdb"
    seed_fixture_gold_duckdb(gold_db)

    with _open_role(monkeypatch, "owner") as owner:
        ensure_serving_schema(owner)
        with owner.transaction():
            owner.execute(
                "TRUNCATE state.serving_active_release, state.serving_release_events, "
                "state.serving_releases, state.serving_outbox, state.serving_scope_seq, "
                "state.serving_release_leases CASCADE"
            )
        publish_scope(
            owner,
            gold_db,
            scope="hourly",
            as_of_utc=datetime(2026, 12, 29, 4, 0, tzinfo=UTC),
            release_id="hourly-20261229T040000Z-harnesspg",
        )
        publish_scope(
            owner,
            gold_db,
            scope="daily",
            as_of_utc=datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
            release_id="daily-20261229T000000Z-harnesspg",
        )
        # Simulate an isolated DEGRADED hourly publish in state.serving_releases (49/50, ETH degraded).
        with owner.transaction():
            owner.execute(
                "UPDATE state.serving_releases "
                "SET publish_health = 'DEGRADED', "
                "    coverage_summary = '{\"coverage_pct\":98.0,\"healthy_symbols\":49,\"total_symbols\":50,\"degraded_symbols\":[\"ETH\"]}'::jsonb "
                "WHERE release_id = 'hourly-20261229T040000Z-harnesspg'"
            )

    with _open_role(monkeypatch, "reader") as reader:
        # Confirm reader cannot query state schema directly.
        with pytest.raises(InsufficientPrivilege):
            reader.execute("SELECT * FROM state.serving_releases LIMIT 1")
        reader.rollback()

        rev, snap = read_serving_harness_snapshot(reader)
        assert rev is not None and snap is not None
        assert snap.source == "serving"
        assert snap.screener_details  # Full 6-factor rank_* columns loaded in same REPEATABLE READ tx

        engine = QuantCopilotEngine()
        # 1. Six-factor attribution uses real rank_* percentiles from PG16 serving.screener_score.
        first_sym = next(iter(sorted(snap.symbols)))
        r_score = engine.ask(CopilotRequest(preset_id="explain_screener", symbol=first_sym), snap)
        assert r_score.mode == "deterministic"
        assert r_score.evidence[0].metrics["detail_level"] == "full_percentiles"
        assert r_score.versions.release_ids["daily"] == "daily-20261229T000000Z-harnesspg"

        # 2. Data quality picks up DEGRADED release_health + UTC stale detection.
        r_qual = engine.ask(
            CopilotRequest(preset_id="data_quality"),
            snap,
            now_utc=datetime(2026, 12, 29, 9, 44, tzinfo=UTC),
        )
        assert "DEGRADED_SCOPE:hourly" in r_qual.warnings
        assert "STALE_SCOPE:hourly" in r_qual.warnings

        # 3. Sector & ranking tool separates RANKED and PARTIAL cohorts cleanly.
        r_sec = engine.ask(CopilotRequest(preset_id="sector_ranking"), snap)
        assert r_sec.evidence[0].metrics["cohorts_separated"] is True
        assert any(link["hash"] == "sectors" for link in r_sec.related_links)

        # 4. Parameterized multi-filter works directly over real PG16 Serving views.
        r_flt = engine.ask(CopilotRequest(preset_id="asset_filter"), snap)
        assert r_flt.tool_calls[0].tool_name == "screen_assets_by_filter"
        assert r_flt.evidence[0].metrics["universe_size"] >= 1
