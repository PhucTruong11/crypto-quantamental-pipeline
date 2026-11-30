import os
import subprocess
import tempfile
from pathlib import Path

import duckdb
from db import connect


def main():
    if not os.environ.get("KAFKA_BOOTSTRAP") or os.environ.get("LAKE_URI") != "file:///data/lake":
        raise RuntimeError("Local smoke check requires the project settings and mounted local lake")
    cgroup = Path("/sys/fs/cgroup")
    for key in ("memory.max", "memory.swap.max", "cpu.max", "pids.max"):
        print(f"{key}={(cgroup / key).read_text().strip()}")
    with connect("owner") as conn:
        assert conn.execute("SELECT has_schema_privilege('state','CREATE'), "
                            "has_schema_privilege('serving','CREATE')").fetchone() == (True, True)
        # A rollback checks writes without introducing fixtures into the shared database.
        with conn.transaction(force_rollback=True):
            conn.execute("CREATE TABLE state.platform_probe_tx (id integer)")
            conn.execute("INSERT INTO state.platform_probe_tx VALUES (1)")
            assert conn.execute("SELECT count(*) FROM state.platform_probe_tx").fetchone() == (1,)
    with tempfile.TemporaryDirectory(dir="/data/lake") as lake, tempfile.TemporaryDirectory(dir="/data/duckdb") as work:
        path = str(Path(work) / "probe.duckdb")
        env = {**os.environ, "SMOKE_DUCKDB_PATH": path, "DBT_LOG_PATH": work}
        subprocess.run(["dbt", "build", "--project-dir", "/app/dbt", "--target", "smoke",
                        "--target-path", str(Path(work) / "target")], env=env, check=True)
        with duckdb.connect(path, read_only=True) as db:
            output = str(Path(lake) / "probe.parquet")
            db.sql("SELECT n FROM platform_probe").write_parquet(output)
            assert db.execute("SELECT n FROM read_parquet(?)", [output]).fetchone() == (2,)
    print("PASS warehouse identity, transaction rollback, dbt build, DuckDB and Parquet round trip")


if __name__ == "__main__":
    main()
