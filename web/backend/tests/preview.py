"""Small deterministic Parquet fixture shared by API and browser CI."""
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from dashboard import data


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


if __name__ == "__main__":
    root = Path(sys.argv[1])
    folder = root / "fixture"
    folder.mkdir(parents=True)
    for name, rows in preview_data().items():
        pq.write_table(pa.Table.from_pylist(rows), folder / f"{name}.parquet")
    (root / "current").write_text(folder.name, encoding="utf-8")
