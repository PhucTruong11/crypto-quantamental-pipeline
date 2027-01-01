"""Offline unit tests for Serving WAP extraction, checksum precision, and watchdog checks."""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from dashboard.data import display_value
from src.load.wap import (
    AuditFailedError,
    _default_release_id,
    _validate_release_id,
    extract_scope_payload,
)
from src.ops.watchdog import inspect_serving_health


def seed_fixture_gold_duckdb(
    db_path: Path,
    *,
    day: date = date(2026, 12, 24),
    btc_close: Decimal = Decimal("95000.123456789012345678"),
    zk_revenue_30d: Decimal = Decimal("-144.500000000000000000"),
    screener_day: date | None = None,
    fundamental_snapshot_dt: date | None = None,
    hourly_as_of: datetime = datetime(2026, 12, 24, 23, 0, tzinfo=UTC),
    ops_evaluated_at: datetime = datetime(2026, 12, 25, 0, 15, tzinfo=UTC),
    include_defi_history: bool = True,
    corrupt_nan: bool = False,
) -> None:
    """Create a complete, hand-verifiable Gold + Ops DuckDB fixture."""
    sc_day = screener_day or day
    fund_dt = fundamental_snapshot_dt or day
    day_bar_ts = datetime(day.year, day.month, day.day, 0, 0, tzinfo=UTC)
    day_close_ts = datetime(day.year, day.month, day.day, 23, 59, 59, 999000, tzinfo=UTC)
    ingested_ts = ops_evaluated_at

    if db_path.exists():
        db_path.unlink()

    with duckdb.connect(str(db_path)) as con:
        con.execute("SET TimeZone='UTC'")
        con.execute("CREATE SCHEMA main_gold")
        con.execute("CREATE SCHEMA main_ops")

        # 1. fact_price_1h + feature_orderflow_1h (24 hours for BTC and ZK on `day`)
        con.execute(
            """
            CREATE TABLE main_gold.fact_price_1h (
                symbol VARCHAR, sector VARCHAR, bar_ts TIMESTAMPTZ, close_time TIMESTAMPTZ,
                bar_date DATE, open DECIMAL(38,18), high DECIMAL(38,18), low DECIMAL(38,18),
                close DECIMAL(38,18), volume DECIMAL(38,18), quote_asset_volume DECIMAL(38,18),
                number_of_trades BIGINT, prev_close_1h DECIMAL(38,18), pct_return_1h DOUBLE,
                _ingested_at TIMESTAMPTZ
            )
            """
        )
        con.execute(
            """
            CREATE TABLE main_gold.feature_orderflow_1h (
                symbol VARCHAR, sector VARCHAR, bar_ts TIMESTAMPTZ, bar_date DATE,
                session_bucket VARCHAR, is_missing BOOLEAN, quote_asset_volume DECIMAL(38,18),
                number_of_trades BIGINT, pct_return_1h DOUBLE, taker_buy_ratio DOUBLE,
                taker_sell_quote_vol DECIMAL(38,18), net_taker_flow_usd DECIMAL(38,18),
                avg_trade_size_usd DOUBLE, vol_zscore_24h DOUBLE, _ingested_at TIMESTAMPTZ
            )
            """
        )
        start_h = hourly_as_of - timedelta(hours=23)
        for sym, sec, px in [("BTC", "Layer1", btc_close), ("ZK", "Layer2", Decimal("0.250000000000000000"))]:
            for offset in range(24):
                bts = start_h + timedelta(hours=offset)
                cts = bts + timedelta(minutes=59, seconds=59, microseconds=999000)
                bucket = "Asia" if bts.hour < 8 else ("Europe" if bts.hour < 16 else "US")
                con.execute(
                    "INSERT INTO main_gold.fact_price_1h VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [sym, sec, bts, cts, bts.date(), px, px, px, px, Decimal("10"), Decimal("1000"), 100, px, 0.0, ingested_ts],
                )
                # Make hour 0 of ZK missing and hour 1 of BTC exactly 0.0 net flow to test 0 vs NULL!
                is_miss = (sym == "ZK" and offset == 0)
                net_flow = None if is_miss else (Decimal("0") if (sym == "BTC" and offset == 1) else Decimal("50"))
                vol = None if is_miss else Decimal("1000")
                trades = None if is_miss else 100
                z_val = float("nan") if (corrupt_nan and sym == "BTC" and offset == 0) else 0.5
                con.execute(
                    "INSERT INTO main_gold.feature_orderflow_1h VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [
                        sym, sec, bts, bts.date(), bucket, is_miss, vol, trades,
                        None if is_miss else 0.0, None if is_miss else 0.525,
                        None if is_miss else Decimal("475"), net_flow,
                        None if is_miss else 10.0, None if is_miss else z_val,
                        None if is_miss else ingested_ts,
                    ],
                )

        con.execute(
            """
            CREATE TABLE main_gold.asset_baseline_7d (
                symbol VARCHAR, sector VARCHAR, as_of_bar_ts TIMESTAMPTZ, bars_available_7d INTEGER,
                baseline_status VARCHAR, avg_vol_5m_usd DOUBLE, std_vol_5m_usd DOUBLE,
                avg_taker_buy_7d DOUBLE, std_taker_buy_7d DOUBLE, hourly_ret_std_7d DOUBLE,
                avg_trade_size_7d DOUBLE
            )
            """
        )
        for sym, sec in [("BTC", "Layer1"), ("ZK", "Layer2")]:
            con.execute(
                "INSERT INTO main_gold.asset_baseline_7d VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                [sym, sec, hourly_as_of, 168, "READY", 83.33, 5.0, 0.525, 0.01, 0.005, 10.0],
            )

        # 2. Daily tables
        con.execute(
            """
            CREATE TABLE main_gold.fact_price_daily (
                symbol VARCHAR, sector VARCHAR, bar_date DATE, bar_ts TIMESTAMPTZ,
                close_time TIMESTAMPTZ, open DECIMAL(38,18), high DECIMAL(38,18),
                low DECIMAL(38,18), close DECIMAL(38,18), volume DECIMAL(38,18),
                quote_asset_volume DECIMAL(38,18), number_of_trades BIGINT,
                taker_buy_ratio DOUBLE, pct_return_1d DOUBLE, okx_close DECIMAL(38,18),
                okx_close_diff_pct DOUBLE, has_okx_reconciliation BOOLEAN, _ingested_at TIMESTAMPTZ
            )
            """
        )
        con.execute(
            "INSERT INTO main_gold.fact_price_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "BTC", "Layer1", day, day_bar_ts, day_close_ts,
                btc_close, btc_close, btc_close, btc_close,
                Decimal("100"), Decimal("9500000"), 5000, 0.55, 0.01,
                btc_close, 0.0, True, ingested_ts,
            ],
        )
        con.execute(
            "INSERT INTO main_gold.fact_price_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "ZK", "Layer2", day, day_bar_ts, day_close_ts,
                Decimal("0.25"), Decimal("0.26"), Decimal("0.24"), Decimal("0.25"),
                Decimal("1000"), Decimal("250"), 200, 0.48, -0.02,
                Decimal("0.255"), 0.02, True, ingested_ts,
            ],
        )

        con.execute(
            """
            CREATE TABLE main_gold.feature_technical_daily (
                symbol VARCHAR, sector VARCHAR, bar_date DATE, close DECIMAL(38,18),
                ret_1d DOUBLE, ret_7d DOUBLE, ret_30d DOUBLE, ma_7 DOUBLE, ma_30 DOUBLE,
                dist_from_ma30_pct DOUBLE, vol_30d_ann DOUBLE, quote_vol_30d_avg DOUBLE,
                drawdown_90d DOUBLE, bars_history_count INTEGER
            )
            """
        )
        for sym, sec, px in [("BTC", "Layer1", btc_close), ("ZK", "Layer2", Decimal("0.25"))]:
            con.execute(
                "INSERT INTO main_gold.feature_technical_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [sym, sec, day, px, 0.01, 0.03, 0.1, float(px), float(px), 0.0, 0.4, 1000.0, -0.05, 90],
            )

        con.execute(
            """
            CREATE TABLE main_gold.fact_protocol_fundamental (
                symbol VARCHAR, snapshot_dt DATE, sector VARCHAR,
                tvl_usd DECIMAL(38,18), tvl_status VARCHAR,
                fees_24h_usd DECIMAL(38,18), fees_24h_status VARCHAR,
                fees_7d_usd DECIMAL(38,18), fees_7d_status VARCHAR,
                fees_30d_usd DECIMAL(38,18), fees_30d_status VARCHAR,
                revenue_24h_usd DECIMAL(38,18), revenue_24h_status VARCHAR,
                revenue_7d_usd DECIMAL(38,18), revenue_7d_status VARCHAR,
                revenue_30d_usd DECIMAL(38,18), revenue_30d_status VARCHAR,
                fee_tvl_ann DOUBLE, rev_tvl_ann DOUBLE, rev_to_fee_ratio DOUBLE,
                ps_fees_ann DOUBLE, ps_rev_ann DOUBLE,
                fundamental_coverage_ratio DOUBLE, fundamental_tier VARCHAR, _ingested_at TIMESTAMPTZ
            )
            """
        )
        con.execute(
            "INSERT INTO main_gold.fact_protocol_fundamental VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "BTC", fund_dt, "Layer1", None, "unmapped",
                None, "unmapped", None, "unmapped", None, "unmapped",
                None, "unmapped", None, "unmapped", None, "unmapped",
                None, None, None, None, None, 0.0, "NON_DEFI_OR_UNMAPPED", ingested_ts,
            ],
        )
        con.execute(
            "INSERT INTO main_gold.fact_protocol_fundamental VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "ZK", fund_dt, "Layer2", Decimal("50000000"), "ok",
                Decimal("0"), "ok", Decimal("100"), "ok", Decimal("3000"), "ok",
                Decimal("-50"), "ok", Decimal("-100"), "ok", zk_revenue_30d, "ok",
                0.00073, -0.000035, -0.048, None, None, 1.0, "FULL", ingested_ts,
            ],
        )

        con.execute(
            """
            CREATE TABLE main_gold.fact_sector_correlation (
                symbol VARCHAR, sector VARCHAR, as_of_dt DATE, pair_days_30d INTEGER,
                corr_vs_btc_30d DOUBLE, beta_vs_btc_30d DOUBLE, ret_30d DOUBLE,
                btc_ret_30d DOUBLE, residual_return_30d DOUBLE
            )
            """
        )
        con.execute("INSERT INTO main_gold.fact_sector_correlation VALUES ('BTC','Layer1',?,30,1.0,1.0,0.1,0.1,0.0)", [sc_day])
        con.execute("INSERT INTO main_gold.fact_sector_correlation VALUES ('ZK','Layer2',?,30,0.8,1.2,0.05,0.1,-0.07)", [sc_day])

        con.execute(
            """
            CREATE TABLE main_gold.fact_sector_corr_matrix (
                sector_a VARCHAR, sector_b VARCHAR, as_of_dt DATE,
                pair_days_30d INTEGER, sector_corr_30d DOUBLE
            )
            """
        )
        con.execute("INSERT INTO main_gold.fact_sector_corr_matrix VALUES ('Layer1','Layer1',?,30,1.0)", [sc_day])
        con.execute("INSERT INTO main_gold.fact_sector_corr_matrix VALUES ('Layer1','Layer2',?,30,0.8)", [sc_day])
        con.execute("INSERT INTO main_gold.fact_sector_corr_matrix VALUES ('Layer2','Layer1',?,30,0.8)", [sc_day])
        con.execute("INSERT INTO main_gold.fact_sector_corr_matrix VALUES ('Layer2','Layer2',?,30,1.0)", [sc_day])

        con.execute(
            """
            CREATE TABLE main_gold.screener_score (
                symbol VARCHAR, sector VARCHAR, is_active BOOLEAN, as_of_dt DATE, close DECIMAL(38,18),
                ret_7d DOUBLE, ret_30d DOUBLE, vol_30d_ann DOUBLE, quote_vol_30d_avg DOUBLE,
                avg_taker_buy_7d DOUBLE, beta_vs_btc_30d DOUBLE, residual_return_30d DOUBLE,
                fundamental_snapshot_dt DATE, fundamental_age_days INTEGER, fundamental_freshness VARCHAR,
                tvl_usd DECIMAL(38,18), fees_30d_usd DECIMAL(38,18), revenue_30d_usd DECIMAL(38,18),
                fee_tvl_ann DOUBLE, fundamental_tier VARCHAR,
                rank_momentum DOUBLE, rank_taker_flow DOUBLE, rank_liquidity DOUBLE,
                rank_low_vol DOUBLE, rank_fees DOUBLE, rank_fee_tvl DOUBLE,
                factors_available INTEGER, data_completeness DOUBLE,
                composite_score_weighted DOUBLE, strict_fundamental_score DOUBLE,
                ranking_status VARCHAR, sector_rank INTEGER
            )
            """
        )
        con.execute(
            "INSERT INTO main_gold.screener_score VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "BTC", "Layer1", True, sc_day, btc_close, 0.03, 0.1, 0.4, 9500000.0, 0.55, 1.0, 0.0,
                None, None, "NOT_APPLICABLE", None, None, None, None, "NON_DEFI_OR_UNMAPPED",
                1.0, 1.0, 1.0, 1.0, None, None, 4, 4 / 6, 1.0, None, "PARTIAL", 1,
            ],
        )
        con.execute(
            "INSERT INTO main_gold.screener_score VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [
                "ZK", "Layer2", True, sc_day, Decimal("0.25"), -0.01, 0.05, 0.6, 250.0, 0.48, 1.2, -0.07,
                fund_dt, 0, "FRESH", Decimal("50000000"), Decimal("3000"), zk_revenue_30d, 0.00073, "FULL",
                0.5, 0.5, 0.5, 0.5, 1.0, 1.0, 6, 1.0, 0.65, 0.65, "RANKED", 1,
            ],
        )

        con.execute(
            """
            CREATE TABLE main_gold.insight_sector (
                sector VARCHAR, as_of_dt DATE, asset_count INTEGER, ranked_count INTEGER,
                partial_count INTEGER, not_rankable_count INTEGER, tvl_reporting_assets INTEGER,
                fees_reporting_assets INTEGER, total_tvl_usd DECIMAL(38,18),
                total_fees_30d_usd DECIMAL(38,18), total_revenue_30d_usd DECIMAL(38,18),
                sector_fee_tvl_ann DOUBLE, avg_ret_7d DOUBLE, avg_ret_30d DOUBLE,
                avg_residual_return_30d DOUBLE, avg_beta_vs_btc_30d DOUBLE, avg_taker_buy_7d DOUBLE,
                asia_avg_taker_buy_7d DOUBLE, europe_avg_taker_buy_7d DOUBLE, us_avg_taker_buy_7d DOUBLE,
                asia_quote_vol_share_7d DOUBLE, europe_quote_vol_share_7d DOUBLE, us_quote_vol_share_7d DOUBLE
            )
            """
        )
        con.execute(
            "INSERT INTO main_gold.insight_sector VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ["Layer1", sc_day, 1, 0, 1, 0, 0, 0, None, None, None, None, 0.03, 0.1, 0.0, 1.0, 0.55, 0.55, 0.55, 0.55, 0.33, 0.33, 0.34],
        )
        con.execute(
            "INSERT INTO main_gold.insight_sector VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ["Layer2", sc_day, 1, 1, 0, 0, 1, 1, Decimal("50000000"), Decimal("3000"), zk_revenue_30d, 0.00073, -0.01, 0.05, -0.07, 1.2, 0.48, 0.48, 0.48, 0.48, 0.33, 0.33, 0.34],
        )

        if include_defi_history:
            con.execute(
                """
                CREATE TABLE main_gold.fact_defillama_history (
                    symbol VARCHAR, metric_date DATE, chain_name VARCHAR, tvl_slug VARCHAR,
                    fees_slug VARCHAR, _ingested_at TIMESTAMPTZ,
                    tvl_usd DECIMAL(38,18), tvl_status VARCHAR,
                    fees_usd DECIMAL(38,18), fees_status VARCHAR,
                    revenue_usd DECIMAL(38,18), revenue_status VARCHAR,
                    fees_7d_usd DECIMAL(38,18), fees_30d_usd DECIMAL(38,18),
                    revenue_7d_usd DECIMAL(38,18), revenue_30d_usd DECIMAL(38,18)
                )
                """
            )
            con.execute(
                "INSERT INTO main_gold.fact_defillama_history VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    "ZK", day, "zkSync Era", "zksync-era", "zksync-era", ingested_ts,
                    Decimal("50000000"), "ok", Decimal("0"), "ok", Decimal("-50"), "ok",
                    Decimal("100"), Decimal("3000"), Decimal("-100"), zk_revenue_30d,
                ],
            )

        # 3. Ops tables
        con.execute(
            """
            CREATE TABLE main_ops.ops_symbol_freshness (
                symbol VARCHAR, sector VARCHAR, dataset VARCHAR, is_configured BOOLEAN,
                latest_ts TIMESTAMPTZ, latest_ingested_at TIMESTAMPTZ, lag_hours INTEGER,
                freshness_status VARCHAR, evaluated_at_utc TIMESTAMPTZ
            )
            """
        )
        con.execute(
            "INSERT INTO main_ops.ops_symbol_freshness VALUES ('BTC','Layer1','binance_ohlcv_1h',TRUE,?,?,1,'FRESH',?)",
            [hourly_as_of, ingested_ts, ops_evaluated_at],
        )
        con.execute(
            "INSERT INTO main_ops.ops_symbol_freshness VALUES ('ZK','Layer2','binance_ohlcv_1h',TRUE,?,?,1,'FRESH',?)",
            [hourly_as_of, ingested_ts, ops_evaluated_at],
        )

        con.execute(
            """
            CREATE TABLE main_ops.ops_quality_summary (
                as_of_dt DATE, evaluated_at_utc TIMESTAMPTZ, total_assets INTEGER,
                ranked_assets INTEGER, partial_assets INTEGER, stale_fundamental_assets INTEGER,
                fresh_series INTEGER, warn_series INTEGER, stale_series INTEGER,
                not_configured_series INTEGER, okx_outliers_total INTEGER, pipeline_status VARCHAR
            )
            """
        )
        con.execute(
            "INSERT INTO main_ops.ops_quality_summary VALUES (?,?,2,1,1,0,2,0,0,0,1,'HEALTHY')",
            [sc_day, ops_evaluated_at],
        )


@pytest.mark.parametrize(("scope", "model", "bad"), [
    ("daily", "fact_price_daily", "high = low - 1"),
    ("daily", "fact_price_daily", "taker_buy_ratio = 1.1"),
    ("hourly", "fact_price_1h", "volume = -1"),
    ("hourly", "feature_orderflow_1h", "net_taker_flow_usd = 2000"),
    ("hourly", "feature_orderflow_1h",
     "quote_asset_volume = 1000000000000, net_taker_flow_usd = '-1000000000000.000000000000000001'"),
])
def test_market_quality_before_publish(tmp_path, scope, model, bad):
    path = tmp_path / "market.duckdb"
    seed_fixture_gold_duckdb(path)
    before = extract_scope_payload(path, scope)
    with duckdb.connect(str(path)) as db:
        db.execute(f"UPDATE main_gold.{model} SET {bad} WHERE symbol = 'BTC'")
    with pytest.raises(AuditFailedError, match=model):
        extract_scope_payload(path, scope)
    seed_fixture_gold_duckdb(tmp_path / "corrected.duckdb")
    restored = extract_scope_payload(tmp_path / "corrected.duckdb", scope)
    assert restored.checksum_sha256 == before.checksum_sha256


def test_trace_frozen_release_and_reject_mismatched_source(tmp_path):
    import hashlib
    from scripts.trace_source import trace
    from src.common.lake_writer import LocalLakeWriter

    path = tmp_path / "frozen.duckdb"
    seed_fixture_gold_duckdb(path)
    checksum = extract_scope_payload(path, "hourly").checksum_sha256
    dataset = "binance_ohlcv_1h"
    import json
    from src.ingestion.universe import build_snapshot, save_snapshot

    snapshot = build_snapshot([{"symbol": "BTC", "binance_symbol": "BTCUSDT"}])
    save_snapshot(tmp_path, snapshot)
    ts = int(datetime(2026, 12, 24, tzinfo=UTC).timestamp()) * 1000
    close = "95000.123456789012345678"
    body = json.dumps([[ts, close, close, close, close, "10", ts + 3599999, "1000", 100, "5", "500", "0"]]).encode()
    digest = hashlib.sha256(body).hexdigest()
    raw = LocalLakeWriter(tmp_path).raw("binance", "ohlcv_1h", body, {
        "universe_version": snapshot["version"], "status": 200, "label": "binance/BTCUSDT/1h/0",
        "url": "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1h&timeZone=0",
        "body_sha256": digest, "run_id": "r1", "file": "page.json", "received_at": "2026-12-25T00:15:00Z",
    })
    with duckdb.connect(str(path)) as db:
        db.execute("SET TimeZone='UTC'")
        db.execute("CREATE SCHEMA main_silver")
        db.execute("""CREATE TABLE main_silver.stg_ohlcv_1h AS
                    SELECT symbol, bar_ts, close, _ingested_at, 'r1' AS _run_id,
                           ? AS _body_sha256, ? AS _raw_file
                    FROM main_gold.fact_price_1h WHERE symbol='BTC' ORDER BY bar_ts LIMIT 1""", [digest, raw])
        at = db.execute("SELECT bar_ts FROM main_silver.stg_ohlcv_1h").fetchall()[0][0]
        folder = tmp_path / "bronze" / dataset / f"dt={at.date()}"
        folder.mkdir(parents=True)
        db.table("main_silver.stg_ohlcv_1h").write_parquet(str(folder / "part-0.parquet"))
    args = tmp_path, path, dataset, "BTC", at
    assert trace(*args, checksum)["run_id"] == "r1"
    # A valid receipt for a different close must fail even when all transformed layers agree.
    forged = body.replace(b"123456789012345678", b"123456789012345679")
    meta, _ = LocalLakeWriter.read_raw(tmp_path / raw)
    bad_digest = hashlib.sha256(forged).hexdigest()
    bad_file = LocalLakeWriter(tmp_path).raw("binance", "ohlcv_1h", forged, {
        **meta, "body_sha256": bad_digest, "file": "other.json"})
    with duckdb.connect(str(path)) as db:
        db.execute("UPDATE main_silver.stg_ohlcv_1h SET _body_sha256=?, _raw_file=?", [bad_digest, bad_file])
        db.table("main_silver.stg_ohlcv_1h").write_parquet(str(folder / "part-0.parquet"))
    with pytest.raises(ValueError, match="Raw observation mismatch"):
        trace(*args, checksum)
    with pytest.raises(ValueError, match="Release checksum"):
        trace(*args, "wrong")
    with duckdb.connect(str(path)) as db:
        db.execute("UPDATE main_silver.stg_ohlcv_1h SET close=42")
    with pytest.raises(ValueError, match="observation mismatch"):
        trace(*args, checksum)


def test_hourly_retention_preserves_daily_lineage():
    from unittest.mock import MagicMock, patch
    from src.load.wap import prune_releases

    conn = MagicMock()
    conn.execute.side_effect = [
        MagicMock(fetchone=lambda: ("active",)),
        MagicMock(fetchall=lambda: [("active",), ("prev",), ("parent",), ("old",)]),
        MagicMock(fetchall=list),
        [("parent",)],
        MagicMock(fetchall=lambda: [("active",), ("prev",), ("parent",), ("old",)]),
        MagicMock(),
    ]
    with patch("src.load.wap.protected_outbox_releases", return_value=set()):
        assert prune_releases(conn, "hourly", keep_releases=2) == ["old"]


def test_decimal_precision_changes_checksum_even_when_float_equal(tmp_path):
    # Two decimals that collapse to the exact same IEEE 754 float64 value.
    d1 = Decimal("95000.0000000000000001")
    d2 = Decimal("95000.0000000000000002")
    assert float(d1) == float(d2)

    p1, p2 = tmp_path / "g1.duckdb", tmp_path / "g2.duckdb"
    seed_fixture_gold_duckdb(p1, btc_close=d1)
    seed_fixture_gold_duckdb(p2, btc_close=d2)

    pay1 = extract_scope_payload(p1, "daily", as_of_utc="2026-12-25T00:00:00Z")
    pay2 = extract_scope_payload(p2, "daily", as_of_utc="2026-12-25T00:00:00Z")

    assert pay1.checksum_sha256 != pay2.checksum_sha256
    assert pay1.tables["fact_price_daily"].control_sums["close"] == d1 + Decimal("0.25")
    assert pay2.tables["fact_price_daily"].control_sums["close"] == d2 + Decimal("0.25")
    assert _default_release_id(pay1) != _default_release_id(pay2)


def test_extraction_preserves_signed_revenue_zero_vs_null_and_rejects_nan(tmp_path):
    db_ok = tmp_path / "ok.duckdb"
    seed_fixture_gold_duckdb(db_ok)
    daily = extract_scope_payload(db_ok, "daily", as_of_utc="2026-12-25T00:00:00Z")
    assert "fact_defillama_history" not in daily.tables
    assert daily.tables["insight_sector"].control_sums["total_revenue_30d_usd"] == Decimal("-144.500000000000000000")
    assert daily.tables["feature_orderflow_daily"].row_count == 2

    hist = extract_scope_payload(db_ok, "history", as_of_utc="2026-12-25T00:00:00Z")
    assert list(hist.tables) == ["fact_defillama_history"]
    assert hist.tables["fact_defillama_history"].row_count == 1
    assert hist.tables["fact_defillama_history"].control_sums["revenue_30d_usd"] == Decimal("-144.500000000000000000")

    db_no_hist = tmp_path / "no_hist.duckdb"
    seed_fixture_gold_duckdb(db_no_hist, include_defi_history=False)
    with pytest.raises(AuditFailedError, match="Required DuckDB source table missing: main_gold.fact_defillama_history"):
        extract_scope_payload(db_no_hist, "history")
    btc_daily = next(r for r in daily.tables["feature_orderflow_daily"].rows if r[0] == "BTC")
    zk_daily = next(r for r in daily.tables["feature_orderflow_daily"].rows if r[0] == "ZK")
    assert btc_daily[2] == 24 and btc_daily[3][1] == 0.0 and btc_daily[4] == Decimal("1150")
    assert zk_daily[2] == 23 and zk_daily[3][0] is None and zk_daily[4] is None

    # Ops extraction keeps watermark_utc=None when no state watermark exists (never fakes from latest_bar_utc)
    ops = extract_scope_payload(
        db_ok,
        "ops",
        watermarks={("binance_ohlcv_1h", "BTC"): (datetime(2026, 12, 24, 23, 0, tzinfo=UTC), "active")},
    )
    rows_by_sym = {r[1]: r for r in ops.tables["pipeline_health"].rows}
    assert rows_by_sym["BTC"][4] == datetime(2026, 12, 24, 23, 0, tzinfo=UTC)
    assert rows_by_sym["ZK"][4] is None
    assert rows_by_sym["ZK"][5] == datetime(2026, 12, 24, 23, 0, tzinfo=UTC)

    db_nan = tmp_path / "nan.duckdb"
    seed_fixture_gold_duckdb(db_nan, corrupt_nan=True)
    with pytest.raises(AuditFailedError, match="Non-finite float"):
        extract_scope_payload(db_nan, "hourly")


def test_release_id_validation_and_display_value_lists():
    assert _validate_release_id("daily-20261225T000000Z-abcdef123456")
    for bad in ("", "../etc", "bad space", "drop;table", "-leading-dash"):
        with pytest.raises(ValueError, match="Invalid release_id"):
            _validate_release_id(bad)

    sanitized = display_value([Decimal("1.25"), 0.0, None, float("nan"), float("inf")])
    assert sanitized == [1.25, 0.0, None, None, None]


def test_watchdog_serving_health_checks_active_lag_and_failures():
    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        def fetchone(self):
            return self._rows[0]

        def fetchall(self):
            return self._rows

    class FakePG:
        def __init__(self, active_rows, failed_rows=()):
            self.active_rows = active_rows
            self.failed_rows = failed_rows

        def execute(self, sql, params=None):
            if "to_regclass" in sql:
                return FakeCursor([(True,)])
            if "is_current = true" in sql:
                return FakeCursor(self.active_rows)
            return FakeCursor(self.failed_rows)

    now = datetime(2026, 12, 25, 2, 30, tzinfo=UTC)
    pg_ok = FakePG(
        active_rows=[
            ("daily", "daily-1", datetime(2026, 12, 25, 0, 0, tzinfo=UTC), now, "PUBLISHED", {"screener_score": 50}),
            ("history", "history-1", datetime(2026, 12, 25, 0, 0, tzinfo=UTC), now, "PUBLISHED", {"fact_defillama_history": 4500}),
            ("hourly", "hourly-1", datetime(2026, 12, 25, 2, 0, tzinfo=UTC), now, "PUBLISHED", {"asset_baseline_7d": 50}),
        ],
    )
    res_ok = inspect_serving_health(pg_ok, as_of_utc=now, max_hourly_lag_hours=3.0, max_daily_lag_hours=30.0)
    assert res_ok["status"] == "healthy" and res_ok["issues"] == []
    assert res_ok["active_releases"]["hourly"]["age_hours"] == 0.5
    assert res_ok["active_releases"]["history"]["age_hours"] == 2.5

    pg_stale_history = FakePG(
        active_rows=[
            ("daily", "daily-1", datetime(2026, 12, 25, 0, 0, tzinfo=UTC), now, "PUBLISHED", {"screener_score": 50}),
            ("history", "history-old", datetime(2026, 12, 22, 0, 0, tzinfo=UTC), now, "PUBLISHED", {"fact_defillama_history": 4500}),
            ("hourly", "hourly-1", datetime(2026, 12, 25, 2, 0, tzinfo=UTC), now, "PUBLISHED", {"asset_baseline_7d": 50}),
        ],
    )
    res_stale_hist = inspect_serving_health(
        pg_stale_history, as_of_utc=now, max_hourly_lag_hours=3.0, max_daily_lag_hours=30.0, max_history_lag_hours=54.0
    )
    assert res_stale_hist["status"] == "degraded"
    assert any("serving_history_age_hours=74.5>54.0" in i for i in res_stale_hist["issues"])

    pg_stale = FakePG(
        active_rows=[
            ("hourly", "hourly-old", datetime(2026, 12, 24, 20, 0, tzinfo=UTC), now, "PUBLISHED", {}),
        ],
        failed_rows=[("daily", "daily-bad", now, "AuditFailedError: mixed dates", now)],
    )
    res_bad = inspect_serving_health(pg_stale, as_of_utc=now, max_hourly_lag_hours=3.0, max_daily_lag_hours=30.0)
    assert res_bad["status"] == "degraded"
    assert "missing_serving_release=daily" in res_bad["issues"]
    assert any("serving_hourly_age_hours=6.5>3.0" in i for i in res_bad["issues"])
    assert res_bad["recent_failures"][0]["release_id"] == "daily-bad"


@pytest.mark.parametrize("venue", ["binance", "okx"])
def test_daily_raw_trace_requires_the_exact_instrument_and_close(tmp_path, venue):
    import json
    from scripts.trace_source import verify_raw
    from src.ingestion.universe import build_snapshot, save_snapshot
    from src.providers.market import BASES

    universe = build_snapshot([{"symbol": "BTC", "binance_symbol": "BTCUSDT", "okx_inst_id": "BTC-USDT"}])
    save_snapshot(tmp_path, universe)
    day = datetime(2026, 12, 24, tzinfo=UTC)
    received = day + timedelta(days=1, minutes=3)
    start = int(day.timestamp() * 1000)
    fields = [start, "100", "101", "90", "99", "1"]
    if venue == "okx":
        instrument = "BTC-USDT"
        path = "/api/v5/market/history-candles?instId=BTC-USDT&bar=1Dutc"
        payload = {"code": "0", "data": [fields + ["1", "99", "1"]]}
    else:
        instrument = "BTCUSDT"
        path = "/api/v3/klines?symbol=BTCUSDT&interval=1d&timeZone=0"
        payload = [fields + [start + 86399999, "99", 1, "1", "99", "0"]]
    meta = dict(status=200, label=f"{venue}/{instrument}/1d/0", url=BASES[venue] + path,
                universe_version=universe["version"], received_at=received.isoformat(),
                run_id="test", business_raw_file="page", body_sha256="test")
    dataset = f"{venue}_ohlcv_1d"
    receipts = {dataset: (meta, json.dumps(payload).encode())}
    verify_raw(tmp_path, dataset, "BTC", day, Decimal(99), received, receipts)
    with pytest.raises(ValueError, match="Raw observation"):
        verify_raw(tmp_path, dataset, "BTC", day, Decimal(98), received, receipts)
    meta["label"] = f"{venue}/ETHUSDT/1d/0"
    with pytest.raises(ValueError, match="URL"):
        verify_raw(tmp_path, dataset, "BTC", day, Decimal(99), received, receipts)


def test_defi_trace_uses_original_universe_and_checks_tvl(tmp_path):
    from scripts.trace_source import verify_raw
    from src.ingestion.universe import build_snapshot, save_snapshot
    from src.providers.market import BASES

    universe = build_snapshot([dict(symbol="BTC", sector="Layer1", chain_name="Bitcoin", tvl_slug="", fees_slug="")])
    save_snapshot(tmp_path, universe)
    received = datetime(2026, 12, 24, tzinfo=UTC)
    receipts = {}
    for source, path, body in [
        ("chains", "/v2/chains", b'[{"name":"Bitcoin","tvl":0}]'),
        ("protocols", "/protocols", b"[]"),
        ("fees", "/overview/fees?dataType=dailyFees", b'{"protocols":[]}'),
        ("revenue", "/overview/fees?dataType=dailyRevenue", b'{"protocols":[]}'),
    ]:
        meta = dict(status=200, label=f"defillama/{source}", url=BASES["defillama"] + path,
                    universe_version=universe["version"], received_at=received.isoformat(),
                    run_id="test", business_raw_file=source, body_sha256="test")
        receipts[source] = (meta, body)
    args = tmp_path, "defillama_daily", "BTC", received.date()
    verify_raw(*args, Decimal(0), received, receipts)
    with pytest.raises(ValueError, match="Raw observation"):
        verify_raw(*args, None, received, receipts)
    receipts.pop("chains")
    with pytest.raises(ValueError, match="Invalid DeFiLlama"):
        verify_raw(*args, Decimal(0), received, receipts)
