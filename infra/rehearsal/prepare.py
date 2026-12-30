"""Prepare a new offline copy for a rehearsal. Never reuse a partially restored target."""
import argparse
import secrets
import shutil
from datetime import datetime
from pathlib import Path

import duckdb

repo = Path(__file__).resolve().parents[2]
lake = repo / ".local/phase1a/2026-12-05/lake"
catalog = repo / ".local/duckdb/crypto_quant_gold.duckdb"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--kafka", action="store_const", dest="lab", const="p5d")
    mode.add_argument("--p63", dest="lab", choices=("p63a", "p63b"))
    lab = parser.parse_args().lab or "p4"
    target = repo / ".local" / lab
    if Path(str(catalog) + ".wal").exists() or not catalog.is_file():
        raise SystemExit("Need a checkpointed DuckDB and idle writers")
    target.mkdir(mode=0o700)
    for folder in (".local", "metrics", "duckdb", "dags", "claims"):
        (target / folder).mkdir()
    for name in ("_crypto_quant_common.py", "crypto_quant_batch_daily.py", "crypto_quant_batch_hourly.py"):
        shutil.copy2(repo / "infra/dags" / name, target / "dags")
    shutil.copytree(repo / "infra/dags/.cosmos", target / "dags/.cosmos")
    shutil.copy2(repo / ".env.example", target / ".env")
    shutil.copy2(catalog, target / "duckdb")
    shutil.copytree(lake, target / "lake")
    host = target.as_posix()
    if target.drive:
        host = "/run/desktop/mnt/host/" + target.drive[0].lower() + host[2:]
    (target / "compose.env").write_text(
        f"DRILL={lab}\nP4_ROOT={host}\n" + "".join(f"P4_{k}={secrets.token_hex(32)}\n" for k in ("META", "PG", "JWT", "API"))
    )
    ddl = []
    for role, cap in (("owner", 6), ("reader", 2)):
        password = secrets.token_hex(24)
        user = f"crypto_quant_{role}"
        (target / ".local" / f"{role}.env").write_text(
            f"PGHOST=warehouse\nPGPORT=5432\nPGDATABASE=crypto_quant_dev\nPGUSER={user}\nPGPASSWORD={password}\n"
        )
        ddl.append(f"CREATE ROLE {user} LOGIN CONNECTION LIMIT {cap} PASSWORD '{password}';")
    ddl.append(r"""CREATE DATABASE crypto_quant_dev OWNER crypto_quant_owner;
\connect crypto_quant_dev
SET ROLE crypto_quant_owner;
REVOKE ALL ON DATABASE crypto_quant_dev FROM PUBLIC;
GRANT CONNECT ON DATABASE crypto_quant_dev TO crypto_quant_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA state;
CREATE SCHEMA serving;
GRANT USAGE ON SCHEMA serving TO crypto_quant_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO crypto_quant_reader;""")
    for path in sorted((repo / "sql/state").glob("*.sql")):
        ddl.append(path.read_text(encoding="utf8").replace("{prefix}", "p1a50_"))
    # Only a trusted, already audited lake. Verify against Serving before running either DAG.
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("SET TimeZone='UTC'")
        for dataset in ("binance_ohlcv_1d", "okx_ohlcv_1d", "binance_ohlcv_1h", "defillama_daily"):
            column = "snapshot_dt" if dataset == "defillama_daily" else "bar_ts"
            files = (target / "lake/bronze" / dataset / "**/*.parquet").as_posix()
            rows = db.execute(f"SELECT symbol, max({column}) FROM read_parquet(?) GROUP BY symbol", [files]).fetchall()
            if not rows:
                raise ValueError(dataset)
            for symbol, stamp in rows:
                if not symbol.isalnum() or stamp is None:
                    raise ValueError(dataset)
                stamp_iso = stamp.isoformat() if isinstance(stamp, datetime) else f"{stamp.isoformat()}T00:00:00+00:00"
                ddl.append("INSERT INTO state.p1a50_ingestion_watermark (symbol,dataset,last_bar_ts,status) "
                           f"VALUES ('{symbol}','{dataset}','{stamp_iso}','active');")
            print(dataset, len(rows), min(t for _, t in rows), max(t for _, t in rows))
    (target / "init.sql").write_text("\n".join(ddl), encoding="utf8")


if __name__ == "__main__":
    main()
