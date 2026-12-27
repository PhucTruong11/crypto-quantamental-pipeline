"""Offline integration tests for dbt Silver layer, incremental receipt guard, and SCD2."""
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

from src.ingestion.schemas import CANDLE_ARROW_SCHEMA, DEFILLAMA_ARROW_SCHEMA, METRICS

REPO = Path(__file__).resolve().parents[2]
AS_OF_UTC = "2026-12-25T06:00:00Z"

MINI_UNIVERSE_CSV = """symbol,binance_symbol,okx_inst_id,name,sector,chain_name,tvl_slug,fees_slug,fallback_exchange,is_active
BTC,BTCUSDT,BTC-USDT,Bitcoin,Layer1,bitcoin,,bitcoin,okx,true
ARB,ARBUSDT,ARB-USDT,Arbitrum,Layer2,arbitrum,,arbitrum,okx,true
DOGE,DOGEUSDT,,Dogecoin,Pay/Meme,,,,okx,true
"""


def _candle_row(
    symbol: str,
    venue: str,
    interval: str,
    bar_ts: datetime,
    price: Decimal,
    ingested_at: datetime,
    *,
    high: Decimal | None = None,
    close: Decimal | None = None,
    close_time: datetime | None = None,
) -> dict:
    step = timedelta(hours=1) if interval == "1h" else timedelta(days=1)
    ct = close_time or (bar_ts + step - (timedelta(milliseconds=1) if venue == "binance" else timedelta(0)))
    hi = high if high is not None else price + Decimal("1.500000000000000000")
    cl = close if close is not None else price + Decimal("0.500000000000000000")
    vol = Decimal("100")
    qvol = vol * cl
    return {
        "symbol": symbol,
        "venue": venue,
        "interval": interval,
        "bar_ts": bar_ts,
        "close_time": ct,
        "open": price,
        "high": hi,
        "low": price - Decimal("0.01"),
        "close": cl,
        "volume": vol,
        "quote_asset_volume": qvol,
        "taker_buy_base_vol": Decimal("60") if venue == "binance" else None,
        "taker_buy_quote_vol": Decimal("60") * cl if venue == "binance" else None,
        "volume_ccy": vol if venue == "okx" else None,
        "number_of_trades": 250 if venue == "binance" else None,
        "raw_fields_json": "[]",
        "_ingested_at": ingested_at,
        "_run_id": "silver-fixture",
        "_body_sha256": "a" * 64,
        "_raw_file": f"raw/{venue}-{interval}-{symbol}.jsonl.gz",
    }


def _write_partitioned(lake: Path, dataset: str, rows: list[dict], schema: pa.Schema, dt_key: str) -> None:
    by_day: dict[date, list[dict]] = {}
    for row in rows:
        day = row[dt_key].date() if isinstance(row[dt_key], datetime) else row[dt_key]
        by_day.setdefault(day, []).append(row)
    for day, group in by_day.items():
        path = lake / "bronze" / dataset / f"dt={day.isoformat()}" / "part-0.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(group, schema=schema), path)


def _setup_silver_fixture(tmp_path: Path, *, invalid: str | None = None) -> tuple[Path, Path]:
    project = tmp_path / "dbt"
    shutil.copytree(REPO / "dbt", project, ignore=shutil.ignore_patterns("target", "logs", ".user.yml"))
    (project / "seeds/dim_asset_universe.csv").write_text(MINI_UNIVERSE_CSV, encoding="utf-8")

    lake = tmp_path / "lake"
    ingested_base = datetime(2026, 12, 24, 23, 55, tzinfo=UTC)
    ingested_after = datetime(2026, 12, 25, 0, 5, tzinfo=UTC)
    prices = {
        "BTC": Decimal("90000.123456789012"),
        "ARB": Decimal("1.250000000000"),
        "DOGE": Decimal("0.320000000000"),
    }

    rows_1h: list[dict] = []
    rows_1d: list[dict] = []
    rows_okx: list[dict] = []
    for day_offset in (0, 1):
        day_start = datetime(2026, 12, 23, tzinfo=UTC) + timedelta(days=day_offset)
        for sym, px in prices.items():
            # 24 contiguous hourly bars per day matching daily OHLCV rollup (scale <= 18 for DECIMAL(38,18))
            day_open = px + Decimal(day_offset) * Decimal("0.1")
            day_close = (day_open * Decimal("1.02")).quantize(Decimal("0.000000000001"))
            day_high = (day_open * Decimal("1.05")).quantize(Decimal("0.000000000001"))
            day_low = (day_open * Decimal("0.98")).quantize(Decimal("0.000000000001"))
            for hr in range(24):
                ts = day_start + timedelta(hours=hr)
                h_open = day_open if hr == 0 else day_close
                h_close = day_close
                h_high = day_high if hr == 12 else max(h_open, h_close)
                h_low = day_low if hr == 6 else min(h_open, h_close)
                r1h = _candle_row(sym, "binance", "1h", ts, h_open, ingested_after, high=h_high, close=h_close)
                r1h["low"] = h_low
                r1h["volume"] = Decimal("10")
                r1h["quote_asset_volume"] = Decimal("10") * day_close
                r1h["taker_buy_base_vol"] = Decimal("6")
                r1h["taker_buy_quote_vol"] = Decimal("6") * day_close
                rows_1h.append(r1h)

            d_row = _candle_row(
                sym,
                "binance",
                "1d",
                day_start,
                day_open,
                ingested_after,
                high=(day_open * Decimal("0.95")).quantize(Decimal("0.000000000001"))
                if (invalid == "high_lt_close" and sym == "BTC" and day_offset == 1)
                else day_high,
                close=day_close,
                close_time=datetime(2026, 12, 26, tzinfo=UTC)
                if (invalid == "unclosed_bar" and sym == "BTC" and day_offset == 1)
                else None,
            )
            d_row["low"] = day_low
            d_row["volume"] = Decimal("240")
            d_row["quote_asset_volume"] = Decimal("240") * day_close
            d_row["taker_buy_base_vol"] = Decimal("144")
            d_row["taker_buy_quote_vol"] = Decimal("144") * day_close
            rows_1d.append(d_row)

            if sym in {"BTC", "ARB"}:
                o_row = _candle_row(sym, "okx", "1d", day_start, day_open, ingested_after, high=day_high, close=day_close)
                o_row["low"] = day_low
                rows_okx.append(o_row)

    _write_partitioned(lake, "binance_ohlcv_1h", rows_1h, CANDLE_ARROW_SCHEMA, "bar_ts")
    _write_partitioned(lake, "binance_ohlcv_1d", rows_1d, CANDLE_ARROW_SCHEMA, "bar_ts")
    _write_partitioned(lake, "okx_ohlcv_1d", rows_okx, CANDLE_ARROW_SCHEMA, "bar_ts")

    # DefiLlama daily: ARB has signed negative L2 revenue; BTC & DOGE keep NULL (never fake 0)
    arb_metrics = {
        "tvl_usd": Decimal("-10.0") if invalid == "negative_tvl" else Decimal("2500000000.123456789012345678"),
        "fees_24h_usd": Decimal("120000.50"),
        "fees_7d_usd": Decimal("840000.50"),
        "fees_30d_usd": Decimal("3600000.50"),
        "revenue_24h_usd": Decimal("-1250.25"),
        "revenue_7d_usd": Decimal("-4500.75"),
        "revenue_30d_usd": Decimal("-15000.50"),
    }
    arb_json = {k: {"status": "ok", "value": str(v)} for k, v in arb_metrics.items()}
    if invalid == "ok_with_null_metric":
        arb_metrics["fees_24h_usd"] = None
        arb_json["fees_24h_usd"] = {"status": "ok", "value": None}

    defi_rows = [
        {
            "symbol": "ARB",
            "snapshot_dt": date(2026, 12, 24),
            "sector": "Layer2",
            **arb_metrics,
            "tvl_source_kind": "chain",
            "metrics_json": json.dumps(arb_json),
            "source_metadata_json": "{}",
            "_ingested_at": ingested_base,
            "_run_id": "silver-fixture",
            "_body_sha256": "{}",
            "_raw_file": "{}",
        },
        {
            "symbol": "DOGE",
            "snapshot_dt": date(2026, 12, 24),
            "sector": "Pay/Meme",
            **{k: None for k in METRICS},
            "tvl_source_kind": "none",
            "metrics_json": json.dumps({k: {"status": "not_configured", "value": None} for k in METRICS}),
            "source_metadata_json": "{}",
            "_ingested_at": ingested_base,
            "_run_id": "silver-fixture",
            "_body_sha256": "{}",
            "_raw_file": "{}",
        },
    ]
    _write_partitioned(lake, "defillama_daily", defi_rows, DEFILLAMA_ARROW_SCHEMA, "snapshot_dt")
    return project, lake


def _run_dbt(project: Path, lake: Path, db_path: Path, target_path: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent))
    assert dbt_bin, "Install requirements-ci.txt"
    cmd = [
        dbt_bin,
        *args,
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
    return subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)


def test_silver_build_incremental_receipt_guard_and_scd2(tmp_path: Path) -> None:
    project, lake = _setup_silver_fixture(tmp_path)
    db_path = tmp_path / "silver.duckdb"

    res = _run_dbt(project, lake, db_path, tmp_path / "t1", ["build", "--select", "+tag:silver"])
    assert res.returncode == 0, res.stdout + res.stderr

    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        assert con.execute("SELECT count(*) FROM main_silver.dim_time_spine_1h").fetchone()[0] == 48
        assert con.execute("SELECT count(DISTINCT session_bucket) FROM main_silver.dim_time_spine_1h").fetchone()[0] == 3
        assert con.execute("SELECT bool_and(not has_orderflow) FROM main_silver.stg_okx_ohlcv_1d").fetchone()[0] is True

        # Signed negative L2 net revenue preserved on ARB; DOGE keeps NULL (never fake 0)
        arb_rev = con.execute(
            "SELECT revenue_30d_usd, revenue_30d_status FROM main_silver.stg_protocol_fundamental WHERE symbol='ARB'"
        ).fetchone()
        assert arb_rev == (Decimal("-15000.500000000000000000"), "ok")
        doge_tvl = con.execute(
            "SELECT tvl_usd, tvl_status FROM main_silver.stg_protocol_fundamental WHERE symbol='DOGE'"
        ).fetchone()
        assert doge_tvl == (None, "not_configured")

        # Decimal(38,18) precision preserved in Silver
        types = {r[0]: r[1] for r in con.execute("DESCRIBE main_silver.stg_ohlcv_1d").fetchall()}
        assert types["close"] == "DECIMAL(38,18)"

    # Incremental receipt guard: newer BTC correction updates; older ARB receipt must NOT revert
    p_day = lake / "bronze/binance_ohlcv_1d/dt=2026-12-24/part-0.parquet"
    existing = pq.ParquetFile(p_day).read().to_pylist()
    orig_btc_close = next(r["close"] for r in existing if r["symbol"] == "BTC")
    orig_arb_close = next(r["close"] for r in existing if r["symbol"] == "ARB")
    updated = []
    for row in existing:
        if row["symbol"] == "BTC":
            row["close"] = orig_btc_close + Decimal("0.250000000000000000")
            row["_ingested_at"] = datetime(2026, 12, 25, 1, 0, tzinfo=UTC)
        elif row["symbol"] == "ARB":
            row["close"] = Decimal("0.990000000000000000")
            row["_ingested_at"] = datetime(2026, 12, 25, 0, 1, tzinfo=UTC)  # older than existing 00:05
        updated.append(row)
    pq.write_table(pa.Table.from_pylist(updated, schema=CANDLE_ARROW_SCHEMA), p_day)

    res_inc = _run_dbt(project, lake, db_path, tmp_path / "t2", ["run", "--select", "stg_ohlcv_1d"])
    assert res_inc.returncode == 0, res_inc.stdout + res_inc.stderr

    with duckdb.connect(str(db_path), read_only=True) as con:
        btc_close = con.execute(
            "SELECT close FROM main_silver.stg_ohlcv_1d WHERE symbol='BTC' AND bar_date=DATE '2026-12-24'"
        ).fetchone()[0]
        arb_close = con.execute(
            "SELECT close FROM main_silver.stg_ohlcv_1d WHERE symbol='ARB' AND bar_date=DATE '2026-12-24'"
        ).fetchone()[0]
        assert btc_close == orig_btc_close + Decimal("0.250000000000000000")
        assert arb_close == orig_arb_close

    # SCD2 history check: mutate ARB active flag -> 2 versions preserved in dim_asset
    mutated_csv = MINI_UNIVERSE_CSV.replace(
        "ARB,ARBUSDT,ARB-USDT,Arbitrum,Layer2,arbitrum,,arbitrum,okx,true",
        "ARB,ARBUSDT,ARB-USDT,Arbitrum,Layer2,arbitrum,,arbitrum,okx,false",
    )
    (project / "seeds/dim_asset_universe.csv").write_text(mutated_csv, encoding="utf-8")
    res_scd = _run_dbt(
        project,
        lake,
        db_path,
        tmp_path / "t3",
        ["build", "--select", "dim_asset_universe", "snap_dim_asset", "dim_asset"],
    )
    assert res_scd.returncode == 0, res_scd.stdout + res_scd.stderr

    with duckdb.connect(str(db_path), read_only=True) as con:
        versions = con.execute(
            "SELECT is_active, is_current FROM main_silver.dim_asset WHERE symbol='ARB' ORDER BY valid_from"
        ).fetchall()
        assert versions == [(True, False), (False, True)]


@pytest.mark.parametrize("invalid", ["high_lt_close", "unclosed_bar", "ok_with_null_metric", "negative_tvl"])
def test_silver_rejects_domain_and_status_violations(tmp_path: Path, invalid: str) -> None:
    project, lake = _setup_silver_fixture(tmp_path, invalid=invalid)
    db_path = tmp_path / "silver-invalid.duckdb"
    res = _run_dbt(project, lake, db_path, tmp_path / "t-bad", ["build", "--select", "+tag:silver"])
    assert res.returncode != 0, f"Silver tests silently accepted invalid case: {invalid}"
