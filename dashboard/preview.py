"""Make an isolated preview from local Gold. Never publish or change the source catalog."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from dashboard.data import OPTIONAL, QUERIES, read_preview, validate
from dashboard.options import fetch_options

LOCAL = Path(__file__).resolve().parents[1] / ".local"


def export_preview(*, options=False):
    destination = LOCAL / "dashboard-preview"
    with TemporaryDirectory(dir=LOCAL) as work:
        folder = Path(work) / "draft"
        folder.mkdir()
        with duckdb.connect(str(LOCAL / "duckdb/crypto_quant_gold.duckdb"), read_only=True,
                            config={"threads": 1}) as db:
            db.execute("SET TimeZone='UTC'")
            for key, sql in {**QUERIES, "flow": OPTIONAL["flow"]}.items():
                table = db.sql(sql.replace("serving.", "main_gold.")).to_arrow_table()
                pq.write_table(table, folder / f"{key}.parquet")
        if options:
            pq.write_table(pa.Table.from_pylist(fetch_options()), folder / "options.parquet")
        data = read_preview(folder)
        if not validate(data):
            raise ValueError("Empty Gold")
        # A new immutable folder avoids mixed generations during refresh.
        release = f"{data['quality'][0]['last_day']}-{Path(work).name}"
        destination.mkdir(exist_ok=True)
        folder.rename(destination / release)
        pointer = Path(work) / "current"
        pointer.write_text(release, encoding="utf-8")
        pointer.replace(destination / "current")
        print(release, len(data["assets"]), "assets,", len(data["bars"]), "daily bars")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--options", action="store_true", help="Include public Deribit BTC and ETH snapshots")
    export_preview(options=parser.parse_args().options)
