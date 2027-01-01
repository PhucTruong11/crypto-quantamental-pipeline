"""R20/R28 Isolated Bronze Audit (cold vs cached) and multi-scale Silver/Gold incremental benchmark."""
from __future__ import annotations

import argparse
import json
import tempfile
import tracemalloc
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from time import perf_counter

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.audit import audit_lake


def benchmark_lake(lake_root: Path, duckdb_path: Path | None = None) -> dict[str, object]:
    stats_cold: dict[str, object] = {}
    t0 = perf_counter()
    cold_report = audit_lake(lake_root, reuse=False, stats=stats_cold)
    cold_ms = round((perf_counter() - t0) * 1000, 2)

    stats_cached: dict[str, object] = {}
    t1 = perf_counter()
    cached_report = audit_lake(lake_root, reuse=True, stats=stats_cached)
    cached_ms = round((perf_counter() - t1) * 1000, 2)

    result: dict[str, object] = {
        "lake_root": str(lake_root),
        "datasets": sorted(cold_report.keys()),
        "bronze_audit_cold_ms": cold_ms,
        "bronze_audit_cached_ms": cached_ms,
        "cache_speedup_ratio": round(cold_ms / cached_ms, 2) if cached_ms > 0 else None,
        "audit_parity_ok": cold_report == cached_report,
        "stats_cold": stats_cold,
        "stats_cached": stats_cached,
    }
    if duckdb_path and duckdb_path.is_file():
        t2 = perf_counter()
        with duckdb.connect(str(duckdb_path), read_only=True) as con:
            tables = con.execute(
                "SELECT table_schema, table_name FROM information_schema.tables "
                "WHERE table_schema IN ('main_silver', 'main_gold', 'main_ops') ORDER BY 1, 2"
            ).fetchall()
            counts = {}
            for schema, name in tables:
                counts[f"{schema}.{name}"] = int(con.execute(f"SELECT count(*) FROM {schema}.{name}").fetchone()[0])
        result["duckdb_scan_ms"] = round((perf_counter() - t2) * 1000, 2)
        result["duckdb_table_counts"] = counts
    return result


def benchmark_synthetic_scales(scales_days: tuple[int, ...] = (30, 180, 365, 1095), symbols: int = 50) -> list[dict[str, object]]:
    """Measure Bronze partition scan + Silver/Gold RANGE-window full vs 1-partition incremental cost (R28)."""
    results: list[dict[str, object]] = []
    sym_names = [f"SYM{i:02d}" for i in range(symbols)]
    end_day = date(2027, 1, 1)

    for days in scales_days:
        tracemalloc.start()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            part_dir = root / "bronze" / "binance_ohlcv_1d"
            part_dir.mkdir(parents=True)
            total_bytes = 0
            start_day = end_day - timedelta(days=days)
            # Group into monthly Parquet shards for realistic scan volume while keeping 1-day leaf partition.
            all_rows = []
            for d_off in range(days):
                cur_d = start_day + timedelta(days=d_off)
                ts = datetime(cur_d.year, cur_d.month, cur_d.day, tzinfo=UTC)
                for idx, sym in enumerate(sym_names):
                    px = 100.0 + idx + (d_off % 17) * 0.5
                    all_rows.append((sym, cur_d, ts, px, 1_000_000.0 + d_off * 100.0))
            schema = pa.schema([
                ("symbol", pa.string()),
                ("bar_date", pa.date32()),
                ("bar_ts", pa.timestamp("us", tz="UTC")),
                ("close", pa.float64()),
                ("quote_asset_volume", pa.float64()),
            ])
            hist_path = part_dir / "history.parquet"
            pq.write_table(
                pa.Table.from_pylist(
                    [
                        {"symbol": r[0], "bar_date": r[1], "bar_ts": r[2], "close": r[3], "quote_asset_volume": r[4]}
                        for r in all_rows[:-symbols]
                    ],
                    schema=schema,
                ),
                hist_path,
                compression="zstd",
            )
            leaf_path = part_dir / f"dt={end_day - timedelta(days=1)}.parquet"
            pq.write_table(
                pa.Table.from_pylist(
                    [
                        {"symbol": r[0], "bar_date": r[1], "bar_ts": r[2], "close": r[3], "quote_asset_volume": r[4]}
                        for r in all_rows[-symbols:]
                    ],
                    schema=schema,
                ),
                leaf_path,
                compression="zstd",
            )
            total_bytes = hist_path.stat().st_size + leaf_path.stat().st_size
            glob_expr = (part_dir / "*.parquet").as_posix()

            with duckdb.connect(":memory:") as con:
                con.execute("SET threads = 1")
                t_full = perf_counter()
                con.execute(f"""
                    CREATE TABLE gold_tech AS
                    SELECT symbol, bar_date, close,
                           avg(close) OVER (PARTITION BY symbol ORDER BY bar_date
                               RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW) AS ma_7,
                           avg(close) OVER (PARTITION BY symbol ORDER BY bar_date
                               RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW) AS ma_30,
                           max(close) OVER (PARTITION BY symbol ORDER BY bar_date
                               RANGE BETWEEN INTERVAL '89 days' PRECEDING AND CURRENT ROW) AS max_90
                    FROM read_parquet('{glob_expr}')
                """)
                full_ms = round((perf_counter() - t_full) * 1000, 2)

                # Single-partition incremental refresh (90-day lookback window around 1 changed day).
                cutoff_day = end_day - timedelta(days=1)
                t_inc = perf_counter()
                con.execute("DELETE FROM gold_tech WHERE bar_date >= ?", [cutoff_day])
                con.execute(f"""
                    INSERT INTO gold_tech
                    WITH scoped AS (
                        SELECT symbol, bar_date, close
                        FROM read_parquet('{glob_expr}')
                        WHERE bar_date >= ?::DATE - INTERVAL '89 days'
                    ),
                    calc AS (
                        SELECT symbol, bar_date, close,
                               avg(close) OVER (PARTITION BY symbol ORDER BY bar_date
                                   RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW) AS ma_7,
                               avg(close) OVER (PARTITION BY symbol ORDER BY bar_date
                                   RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW) AS ma_30,
                               max(close) OVER (PARTITION BY symbol ORDER BY bar_date
                                   RANGE BETWEEN INTERVAL '89 days' PRECEDING AND CURRENT ROW) AS max_90
                        FROM scoped
                    )
                    SELECT * FROM calc WHERE bar_date >= ?
                """, [cutoff_day, cutoff_day])
                inc_ms = round((perf_counter() - t_inc) * 1000, 2)
                row_count = int(con.execute("SELECT count(*) FROM gold_tech").fetchone()[0])

        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        results.append({
            "scale_days": days,
            "symbols": symbols,
            "rows": row_count,
            "parquet_bytes": total_bytes,
            "full_range_build_ms": full_ms,
            "incremental_1part_ms": inc_ms,
            "incremental_speedup": round(full_ms / inc_ms, 2) if inc_ms > 0 else None,
            "python_peak_mib": round(peak_bytes / (1024 * 1024), 2),
        })
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lake-root", type=Path, default=None)
    parser.add_argument("--duckdb-path", type=Path, default=None)
    parser.add_argument("--scales", default="", help="Comma-separated synthetic day scales, e.g. 30,180,365,1095")
    args = parser.parse_args(argv)
    out: dict[str, object] = {}
    if args.lake_root:
        out["lake"] = benchmark_lake(args.lake_root, args.duckdb_path)
    if args.scales:
        scales = tuple(int(x.strip()) for x in args.scales.split(",") if x.strip())
        out["synthetic_scales"] = benchmark_synthetic_scales(scales)
    if not out:
        out["synthetic_scales"] = benchmark_synthetic_scales()
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
