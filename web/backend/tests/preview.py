"""Deterministic Parquet fixtures shared by API unit tests and full browser E2E CI."""
import csv
from datetime import UTC, date, datetime, timedelta
import math
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from dashboard import data

ROOT = Path(__file__).resolve().parents[3]


def preview_data():
    return {
        **{key: [] for key in data.QUERIES},
        "assets": [{"symbol": "BTC", "sector": "Layer1", "day": "2026-12-23", "snapshot": "2026-12-20"}],
        "bars": [{"symbol": "BTC", "day": "2026-12-23", "close": 100, "volume": 10000,
                  "open": 99, "high": 103, "low": 98, "okx": None, "buy": 0.5}],
        "defi": [{"symbol": "BTC", "day": "2026-12-24", "tvl": None, "fees": 0}],
        "sectors": [{"sector": "Layer1", "day": "2026-12-23", "asset_count": 1}],
        "quality": [{"last_day": "2026-12-23"}],
        "flow": [{"symbol": "BTC", "bar_ts": "2026-12-23T23:00:00+00:00", "net": 0}],
    }


def full_preview_data():
    """Generate a self-contained 50-asset, 370-day fixture for full desktop/mobile Playwright E2E."""
    with (ROOT / "dbt/seeds/dim_asset_universe.csv").open(encoding="utf-8", newline="") as handle:
        universe = [row for row in csv.DictReader(handle) if row["is_active"] == "true"]

    end_day = date(2026, 12, 29)
    n_days = 370
    days = [end_day - timedelta(days=n_days - 1 - i) for i in range(n_days)]
    end_hour = datetime(2026, 12, 29, 23, 0, tzinfo=UTC)
    sector_list = sorted({row["sector"] for row in universe})
    sector_counts = {s: sum(1 for r in universe if r["sector"] == s) for s in sector_list}

    bars, assets, defi, defi_history, baseline = [], [], [], [], []
    hourly_bars, flow, hourly_days, exceptions = [], [], [], []
    snap_days = [end_day - timedelta(days=k) for k in (0, 1, 2)]

    for idx, row in enumerate(universe):
        sym, sector = row["symbol"], row["sector"]
        base_price = 90000.0 if sym == "BTC" else 3200.0 if sym == "ETH" else 10.0 + idx * 3.5
        prev_close = None
        closes = []
        for d_i, day in enumerate(days):
            # Non-periodic wave + sharp negative tail days so VaR 95% != VaR 99% and monthly strips vary.
            wave = 0.018 * math.sin((d_i + idx * 3) * 0.21) + 0.009 * math.cos((d_i * 0.07) + idx)
            shock = -0.065 if (d_i + idx) % 73 == 0 else (-0.032 if (d_i + idx) % 29 == 0 else 0.0)
            close = round(base_price * (1.0 + 0.15 * (d_i / n_days) + wave + shock), 4)
            open_p = round(prev_close if prev_close is not None else close * 0.995, 4)
            high = round(max(open_p, close) * 1.015, 4)
            low = round(min(open_p, close) * 0.985, 4)
            chg = None if prev_close is None else round((close - prev_close) / prev_close, 6)
            okx = round(close * (1.02 if (sym == "METIS" and d_i >= n_days - 3) else 1.0005), 4) if row["okx_inst_id"] else None
            vol = round(1_000_000.0 * (1.0 + (idx % 7) * 0.4 + 0.2 * math.sin(d_i * 0.3)), 2)
            buy = round(0.45 + 0.1 * ((idx + d_i) % 5) / 4.0, 4)
            bars.append({
                "symbol": sym, "day": day, "open": open_p, "high": high, "low": low, "close": close,
                "volume": vol, "change_1d": chg, "buy": buy, "okx": okx,
            })
            if okx is not None and abs(okx - close) / close > 0.01:
                exceptions.append({"symbol": sym, "day": day, "close": close, "okx_close": okx,
                                   "spread": round(abs(okx - close) / close, 6)})
            closes.append(close)
            prev_close = close

        ret_7d = round((closes[-1] - closes[-8]) / closes[-8], 6)
        ret_30d = round((closes[-1] - closes[-31]) / closes[-31], 6)
        assets.append({
            "symbol": sym, "sector": sector, "day": end_day, "ret_7d": ret_7d, "ret_30d": ret_30d,
            "vol_30d_ann": round(0.45 + (idx % 10) * 0.04, 4), "beta": round(0.75 + (idx % 6) * 0.08, 4),
            "snapshot": snap_days[0], "freshness": "FRESH",
            "status": "RANKED" if idx % 3 != 2 else "PARTIAL",
            "score": round(0.95 - idx * 0.012, 4), "factors": 6 if idx % 3 != 2 else 4,
            "position": (idx % max(1, sector_counts[sector])) + 1,
        })
        baseline.append({
            "symbol": sym, "last_hour": end_hour, "bars": 168, "status": "READY",
            "buy": round(0.47 + (idx % 9) * 0.012, 4),
        })

        has_defi = bool(row["tvl_slug"] or row["fees_slug"] or row["chain_name"])
        for s_i, s_day in enumerate(snap_days):
            tvl = round(5e8 * (idx + 1) * (1.0 - 0.01 * s_i), 2) if has_defi else None
            fees = round(2e6 * (idx + 1) * (1.0 - 0.02 * s_i), 2) if has_defi else None
            rev = round(fees * 0.4, 2) if fees is not None else None
            defi.append({
                "symbol": sym, "sector": sector, "day": s_day, "tvl": tvl, "fees": fees, "revenue": rev,
                "tvl_status": "ok" if tvl is not None else "not_applicable",
                "fees_30d_status": "ok" if fees is not None else "not_applicable",
                "revenue_30d_status": "ok" if rev is not None else "not_applicable",
            })

        for h_i in range(90):
            h_day = end_day - timedelta(days=89 - h_i)
            tvl = round(4.8e8 * (idx + 1) * (1.0 + 0.001 * h_i), 2) if has_defi else None
            f_day = round(7e4 * (idx + 1) * (1.0 + 0.005 * (h_i % 7)), 2) if has_defi else None
            r_day = round(f_day * 0.35, 2) if f_day is not None else None
            defi_history.append({
                "symbol": sym, "day": h_day, "tvl": tvl, "fees": f_day, "revenue": r_day,
                "fees_30d": round(f_day * 30, 2) if f_day is not None else None,
                "revenue_30d": round(r_day * 30, 2) if r_day is not None else None,
                "tvl_status": "ok" if tvl is not None else "not_applicable",
                "fees_status": "ok" if f_day is not None else "not_applicable",
                "revenue_status": "ok" if r_day is not None else "not_applicable",
            })
            net_by_hour = [round(((h + idx + h_i) % 7 - 3) * 12500.0, 2) for h in range(24)]
            hourly_days.append({
                "symbol": sym, "day": h_day, "hours": 24, "net_by_hour": net_by_hour,
                "net": round(sum(net_by_hour), 2), "volume": round(2.5e7 * (1.0 + (idx % 5) * 0.2), 2),
                "trades": 12000 + idx * 100 + h_i * 10,
            })

        for hr in range(53):
            ts = end_hour - timedelta(hours=52 - hr)
            c_h = round(closes[-1] * (1.0 + 0.004 * math.sin((hr + idx) * 0.3)), 4)
            o_h = round(c_h * 0.999, 4)
            hourly_bars.append({
                "symbol": sym, "bar_ts": ts, "open": o_h, "high": round(max(o_h, c_h) * 1.003, 4),
                "low": round(min(o_h, c_h) * 0.997, 4), "close": c_h, "volume": round(8e4 * (idx + 1), 2),
            })

        for hr in range(168):
            ts = end_hour - timedelta(hours=167 - hr)
            h_utc = ts.hour
            sess = "Asia" if h_utc < 8 else ("Europe" if h_utc < 16 else "US")
            vol_h = round(5e5 * (1.0 + (idx % 5) * 0.3), 2)
            net_h = round(vol_h * (0.08 * math.sin((hr + idx) * 0.4)), 2)
            sell_h = round((vol_h - net_h) / 2.0, 2)
            flow.append({
                "symbol": sym, "bar_ts": ts, "session_name": sess, "is_missing": False,
                "volume": vol_h, "sell": sell_h, "net": net_h, "trades": 1500 + (hr % 24) * 50,
                "z": round(math.sin((hr + idx) * 0.25), 4),
            })

    sectors = [
        {"sector": s, "day": end_day, "asset_count": sector_counts[s],
         "avg_ret_7d": round(0.02 - i * 0.008, 4), "avg_ret_30d": round(0.05 - i * 0.015, 4),
         "avg_taker_buy_7d": round(0.51 - i * 0.005, 4)}
        for i, s in enumerate(sector_list)
    ]
    matrix = [
        {"sector_a": a, "sector_b": b, "day": end_day,
         "corr": 1.0 if a == b else round(0.65 + ((i + j) % 4) * 0.07, 4), "pairs": 30}
        for i, a in enumerate(sector_list) for j, b in enumerate(sector_list)
    ]
    options = []
    for ccy, spot, strikes in (
        ("BTC", 90000.0, [80000.0, 85000.0, 90000.0, 95000.0, 100000.0]),
        ("ETH", 3200.0, [2800.0, 3000.0, 3200.0, 3400.0, 3600.0]),
    ):
        for e_i, exp in enumerate((date(2027, 1, 29), date(2027, 2, 26))):
            for s_i, strike in enumerate(strikes):
                for side in ("C", "P"):
                    options.append({
                        "currency": ccy, "expiry": exp, "strike": strike, "side": side,
                        "as_of": end_hour, "oi": round(120.0 + s_i * 45.0 + e_i * 20.0, 2),
                        "iv": round(52.0 + abs(s_i - 2) * 4.5 + e_i * 2.0, 2), "underlying": spot,
                    })

    return {
        "bars": bars,
        "assets": assets,
        "sectors": sectors,
        "matrix": matrix,
        "defi": defi,
        "snapshot_days": [{"day": d} for d in snap_days],
        "baseline": baseline,
        "quality": [{"first_day": days[0], "last_day": end_day, "candles": len(bars),
                     "compared": sum(1 for b in bars if b["okx"] is not None), "anomalies": len(exceptions)}],
        "exceptions": exceptions,
        "hourly_bars": hourly_bars,
        "flow": flow,
        "options": options,
        "hourly_days": hourly_days,
        "defi_history": defi_history,
    }


if __name__ == "__main__":
    root = Path(sys.argv[1])
    folder = root / "fixture"
    folder.mkdir(parents=True, exist_ok=True)
    for name, rows in full_preview_data().items():
        pq.write_table(pa.Table.from_pylist(rows), folder / f"{name}.parquet")
    (root / "current").write_text(folder.name, encoding="utf-8")
