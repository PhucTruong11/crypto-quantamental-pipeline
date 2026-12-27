"""Offline integration tests for full Bronze -> Silver -> Gold -> Ops build and idempotency."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.check_idempotency import run_idempotency_check, verify_invocation_integrity
from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA, METRICS

REPO = Path(__file__).resolve().parents[2]
AS_OF_UTC = "2026-12-25T06:00:00Z"

GOLD_UNIVERSE_CSV = """symbol,binance_symbol,okx_inst_id,name,sector,chain_name,tvl_slug,fees_slug,fallback_exchange,is_active
BTC,BTCUSDT,BTC-USDT,Bitcoin,Layer1,bitcoin,,bitcoin,okx,true
SOL,SOLUSDT,SOL-USDT,Solana,Layer1,solana,,solana,okx,true
ARB,ARBUSDT,ARB-USDT,Arbitrum,Layer2,arbitrum,,arbitrum,okx,true
DOGE,DOGEUSDT,,Dogecoin,Pay/Meme,,,,okx,true
"""


def _write_partitioned(lake: Path, dataset: str, rows: list[dict], schema: pa.Schema, dt_key: str) -> None:
    by_day: dict[date, list[dict]] = {}
    for row in rows:
        day = row[dt_key].date() if isinstance(row[dt_key], datetime) else row[dt_key]
        by_day.setdefault(day, []).append(row)
    for day, group in by_day.items():
        path = lake / "bronze" / dataset / f"dt={day.isoformat()}" / "part-0.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(group, schema=schema), path)


def _setup_gold_fixture(
    tmp_path: Path,
    *,
    stale_defi_sol: bool = False,
    stale_1h_arb: bool = False,
) -> tuple[Path, Path]:
    project = tmp_path / "dbt"
    shutil.copytree(REPO / "dbt", project, ignore=shutil.ignore_patterns("target", "logs", ".user.yml"))
    (project / "seeds/dim_asset_universe.csv").write_text(GOLD_UNIVERSE_CSV, encoding="utf-8")

    lake = tmp_path / "lake"
    as_of_dt = datetime(2026, 12, 25, 6, 0, tzinfo=UTC)
    ingested_1d = datetime(2026, 12, 25, 0, 15, tzinfo=UTC)

    # 32 closed daily bars: 2026-11-23 .. 2026-12-24 (enough for 30d returns, vol, BTC beta >= 20 pairs)
    base_px = {"BTC": Decimal("80000"), "SOL": Decimal("180"), "ARB": Decimal("1.10"), "DOGE": Decimal("0.30")}
    multipliers = {"BTC": Decimal("1.0"), "SOL": Decimal("1.6"), "ARB": Decimal("1.3"), "DOGE": Decimal("2.1")}
    rows_1d: list[dict] = []
    rows_okx: list[dict] = []
    for offset in range(32):
        day_ts = datetime(2026, 11, 23, tzinfo=UTC) + timedelta(days=offset)
        # Deterministic non-constant return series so var_btc > 0
        wave = Decimal(str(((offset % 5) - 2) * 0.012 + offset * 0.004))
        for sym, bpx in base_px.items():
            px = (bpx * (Decimal("1") + wave * multipliers[sym])).quantize(Decimal("0.000001"))
            op = (px * Decimal("0.995")).quantize(Decimal("0.000001"))
            hi = (px * Decimal("1.015")).quantize(Decimal("0.000001"))
            lo = (px * Decimal("0.985")).quantize(Decimal("0.000001"))
            vol = Decimal("1000.000000")
            qvol = (vol * px).quantize(Decimal("0.000001"))
            rows_1d.append({
                "symbol": sym,
                "venue": "binance",
                "interval": "1d",
                "bar_ts": day_ts,
                "close_time": day_ts + timedelta(days=1) - timedelta(milliseconds=1),
                "open": op,
                "high": hi,
                "low": lo,
                "close": px,
                "volume": vol,
                "quote_asset_volume": qvol,
                "taker_buy_base_vol": Decimal("580.000000"),
                "taker_buy_quote_vol": (Decimal("580.000000") * px).quantize(Decimal("0.000001")),
                "volume_ccy": None,
                "number_of_trades": 1200,
                "raw_fields_json": "[]",
                "_ingested_at": ingested_1d,
                "_run_id": "gold-fixture",
                "_body_sha256": "b" * 64,
                "_raw_file": f"raw/binance-1d-{sym}.jsonl.gz",
            })
            if sym != "DOGE":
                rows_okx.append({
                    "symbol": sym,
                    "venue": "okx",
                    "interval": "1d",
                    "bar_ts": day_ts,
                    "close_time": day_ts + timedelta(days=1),
                    "open": op,
                    "high": hi,
                    "low": lo,
                    "close": px,
                    "volume": vol,
                    "quote_asset_volume": qvol,
                    "taker_buy_base_vol": None,
                    "taker_buy_quote_vol": None,
                    "volume_ccy": vol,
                    "number_of_trades": None,
                    "raw_fields_json": "[]",
                    "_ingested_at": ingested_1d,
                    "_run_id": "gold-fixture",
                    "_body_sha256": "c" * 64,
                    "_raw_file": f"raw/okx-1d-{sym}.jsonl.gz",
                })

    # 168 contiguous closed hourly bars ending at 2026-12-25 05:00 UTC (close_time 05:59:59.999Z <= 06:00Z)
    rows_1h: list[dict] = []
    start_1h = as_of_dt - timedelta(hours=168)
    for h_idx in range(168):
        ts = start_1h + timedelta(hours=h_idx)
        for sym, bpx in base_px.items():
            if stale_1h_arb and sym == "ARB" and h_idx >= 162:
                continue  # Stop ARB 6 hours early -> triggers silent-stale in Layer B ops
            px = (bpx * (Decimal("1") + Decimal(str((h_idx % 7) * 0.002)))).quantize(Decimal("0.000001"))
            op = px
            hi = (px * Decimal("1.005")).quantize(Decimal("0.000001"))
            lo = (px * Decimal("0.995")).quantize(Decimal("0.000001"))
            vol = Decimal("50.000000")
            qvol = (vol * px).quantize(Decimal("0.000001"))
            rows_1h.append({
                "symbol": sym,
                "venue": "binance",
                "interval": "1h",
                "bar_ts": ts,
                "close_time": ts + timedelta(hours=1) - timedelta(milliseconds=1),
                "open": op,
                "high": hi,
                "low": lo,
                "close": px,
                "volume": vol,
                "quote_asset_volume": qvol,
                "taker_buy_base_vol": Decimal("30.000000"),
                "taker_buy_quote_vol": (Decimal("30.000000") * px).quantize(Decimal("0.000001")),
                "volume_ccy": None,
                "number_of_trades": 120,
                "raw_fields_json": "[]",
                "_ingested_at": as_of_dt,
                "_run_id": "gold-fixture",
                "_body_sha256": "d" * 64,
                "_raw_file": f"raw/binance-1h-{sym}.jsonl.gz",
            })

    _write_partitioned(lake, "binance_ohlcv_1h", rows_1h, CANDLE_ARROW_SCHEMA, "bar_ts")
    _write_partitioned(lake, "binance_ohlcv_1d", rows_1d, CANDLE_ARROW_SCHEMA, "bar_ts")
    _write_partitioned(lake, "okx_ohlcv_1d", rows_okx, CANDLE_ARROW_SCHEMA, "bar_ts")

    # Live DeFi snapshots on 2026-12-24 (eligible for as_of_dt=2026-12-24 since _ingested_at UTC date <= 2026-12-24)
    defi_snap_dt = date(2026, 12, 24)
    defi_ingested = datetime(2026, 12, 24, 23, 30, tzinfo=UTC)
    sol_dt = date(2026, 12, 19) if stale_defi_sol else defi_snap_dt
    sol_ing = datetime(2026, 12, 19, 23, 30, tzinfo=UTC) if stale_defi_sol else defi_ingested

    def _defi_row(sym: str, sector: str, snap_dt: date, ing_at: datetime, vals: dict[str, Decimal | None], kind: str) -> dict:
        mjson = {
            k: {"status": "ok" if vals[k] is not None else "not_configured", "value": str(vals[k]) if vals[k] is not None else None}
            for k in METRICS
        }
        return {
            "symbol": sym,
            "snapshot_dt": snap_dt,
            "sector": sector,
            **vals,
            "tvl_source_kind": kind,
            "metrics_json": json.dumps(mjson),
            "source_metadata_json": "{}",
            "_ingested_at": ing_at,
            "_run_id": "gold-fixture",
            "_body_sha256": "{}",
            "_raw_file": "{}",
        }

    full_pos = {
        "tvl_usd": Decimal("5000000000"),
        "fees_24h_usd": Decimal("1500000"),
        "fees_7d_usd": Decimal("10500000"),
        "fees_30d_usd": Decimal("45000000"),
        "revenue_24h_usd": Decimal("750000"),
        "revenue_7d_usd": Decimal("5250000"),
        "revenue_30d_usd": Decimal("22500000"),
    }
    arb_signed = {
        "tvl_usd": Decimal("2500000000"),
        "fees_24h_usd": Decimal("120000"),
        "fees_7d_usd": Decimal("840000"),
        "fees_30d_usd": Decimal("3600000"),
        "revenue_24h_usd": Decimal("-1200"),
        "revenue_7d_usd": Decimal("-8400"),
        "revenue_30d_usd": Decimal("-36000"),
    }
    none_vals = {k: None for k in METRICS}

    defi_rows = [
        _defi_row("BTC", "Layer1", defi_snap_dt, defi_ingested, full_pos, "chain"),
        _defi_row("SOL", "Layer1", sol_dt, sol_ing, full_pos, "chain"),
        _defi_row("ARB", "Layer2", defi_snap_dt, defi_ingested, arb_signed, "chain"),
        _defi_row("DOGE", "Pay/Meme", defi_snap_dt, defi_ingested, none_vals, "none"),
    ]
    _write_partitioned(lake, "defillama_daily", defi_rows, DEFILLAMA_ARROW_SCHEMA, "snapshot_dt")
    return project, lake


def _run_dbt_build(project: Path, lake: Path, db_path: Path, target_path: Path) -> subprocess.CompletedProcess[str]:
    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent))
    assert dbt_bin, "Install requirements-ci.txt"
    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target",
        "dev",
        "--target-path",
        str(target_path),
        "--vars",
        json.dumps({"lake_root": lake.as_posix(), "as_of_utc": AS_OF_UTC}),
    ]
    env = {
        **os.environ,
        "DUCKDB_PATH": str(db_path),
        "DBT_LOG_PATH": str(project.parent / "logs"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "TZ": "UTC",
    }
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=240)


def test_gold_and_ops_full_build_contracts_and_honest_ranking(tmp_path: Path) -> None:
    project, lake = _setup_gold_fixture(tmp_path)
    db_path = tmp_path / "gold.duckdb"
    target = tmp_path / "target"

    res = _run_dbt_build(project, lake, db_path, target)
    assert res.returncode == 0, res.stdout + res.stderr

    integrity = verify_invocation_integrity(target / "manifest.json", target / "run_results.json")
    assert integrity["executed_count"] > 50

    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        screener = {
            r[0]: r[1:]
            for r in con.execute(
                "SELECT symbol, ranking_status, fundamental_freshness, tvl_usd, revenue_30d_usd "
                "FROM main_gold.screener_score"
            ).fetchall()
        }
        assert screener["SOL"][0] == "RANKED" and screener["SOL"][1] == "FRESH"
        assert screener["DOGE"][0] == "PARTIAL" and screener["DOGE"][1] == "NOT_APPLICABLE" and screener["DOGE"][2] is None
        assert screener["ARB"][0] == "RANKED" and screener["ARB"][3] == Decimal("-36000.000000000000000000")

        # 7d hourly baseline READY across all 4 assets
        baselines = con.execute(
            "SELECT symbol, bars_available_7d, baseline_status FROM main_gold.asset_baseline_7d ORDER BY symbol"
        ).fetchall()
        assert baselines == [("ARB", 168, "READY"), ("BTC", 168, "READY"), ("DOGE", 168, "READY"), ("SOL", 168, "READY")]

        # Ops summary healthy with 0 stale series
        ops = con.execute(
            "SELECT total_assets, ranked_assets, partial_assets, stale_series, pipeline_status "
            "FROM main_ops.ops_quality_summary"
        ).fetchone()
        assert ops == (4, 3, 1, 0, "HEALTHY")


def test_gold_degrades_stale_defi_and_ops_catches_silent_stale(tmp_path: Path) -> None:
    project, lake = _setup_gold_fixture(tmp_path, stale_defi_sol=True, stale_1h_arb=True)
    db_path = tmp_path / "gold-stale.duckdb"
    target = tmp_path / "target"

    res = _run_dbt_build(project, lake, db_path, target)
    assert res.returncode == 0, res.stdout + res.stderr

    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        sol = con.execute(
            "SELECT ranking_status, fundamental_freshness, tvl_usd, fees_30d_usd "
            "FROM main_gold.screener_score WHERE symbol='SOL'"
        ).fetchone()
        assert sol == ("PARTIAL", "STALE", None, None)

        arb_ops = con.execute(
            "SELECT freshness_status, lag_hours FROM main_ops.ops_symbol_freshness "
            "WHERE dataset='binance_ohlcv_1h' AND symbol='ARB'"
        ).fetchone()
        assert arb_ops[0] == "STALE" and arb_ops[1] >= 6

        summary = con.execute(
            "SELECT stale_fundamental_assets, stale_series, pipeline_status FROM main_ops.ops_quality_summary"
        ).fetchone()
        # Both ARB (binance_ohlcv_1h lag 6h) and SOL (defillama_daily lag 5d) are flagged STALE
        assert summary == (1, 2, "DEGRADED")

        audit_stale = set(
            con.execute("SELECT symbol, dataset FROM main_audit.assert_no_stale_active_symbols").fetchall()
        )
        assert ("ARB", "binance_ohlcv_1h") in audit_stale
        assert ("SOL", "defillama_daily") in audit_stale


def test_idempotency_checker_and_invocation_tamper_detection(tmp_path: Path) -> None:
    project, lake = _setup_gold_fixture(tmp_path)
    report = run_idempotency_check(
        lake_root=lake,
        as_of_utc=AS_OF_UTC,
        project_dir=project,
        work_dir=tmp_path / "idem-work",
    )
    assert report["status"] == "PASS"
    assert report["full_vs_full"]["relation_count"] >= 18
    assert report["full_vs_full"]["max_float_diff"] <= 1e-9
    assert report["full_vs_incremental"]["max_float_diff"] <= 1e-9

    # Tamper detection (A2 from tasks/plan.md): mismatch invocation_id, missing node, ID swap keeping total count
    m_path = tmp_path / "idem-work/target-full1/manifest.json"
    r_path = tmp_path / "idem-work/target-full1/run_results.json"
    orig_results = json.loads(r_path.read_text(encoding="utf-8"))
    expected_nodes = {r["unique_id"] for r in orig_results["results"]}

    bad_inv = json.loads(json.dumps(orig_results))
    bad_inv["metadata"]["invocation_id"] = "tampered-invocation-id"
    bad_inv_path = tmp_path / "bad_inv.json"
    bad_inv_path.write_text(json.dumps(bad_inv), encoding="utf-8")
    with pytest.raises(ValueError, match="Invocation ID mismatch"):
        verify_invocation_integrity(m_path, bad_inv_path, expected_nodes=expected_nodes)

    missing_node = json.loads(json.dumps(orig_results))
    missing_node["results"].pop()
    missing_path = tmp_path / "missing_node.json"
    missing_path.write_text(json.dumps(missing_node), encoding="utf-8")
    with pytest.raises(ValueError, match="Expected nodes missing"):
        verify_invocation_integrity(m_path, missing_path, expected_nodes=expected_nodes)

    swapped = json.loads(json.dumps(orig_results))
    swapped["results"][0]["unique_id"] = "model.crypto_quant.fake_swapped_node"
    swapped_path = tmp_path / "swapped.json"
    swapped_path.write_text(json.dumps(swapped), encoding="utf-8")
    with pytest.raises(ValueError, match="absent from manifest"):
        verify_invocation_integrity(m_path, swapped_path, expected_nodes=expected_nodes)
