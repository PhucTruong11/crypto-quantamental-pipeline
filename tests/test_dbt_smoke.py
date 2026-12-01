import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import duckdb


def test_dbt_rebuild_and_parquet_round_trip(tmp_path):
    project = Path(__file__).resolve().parents[1] / "dbt"
    database = tmp_path / "probe.duckdb"
    executable = shutil.which("dbt", path=str(Path(sys.executable).parent))
    assert executable, "Install requirements-ci.txt in the active environment"
    environment = {
        **os.environ,
        "DBT_PROFILES_DIR": str(project),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_LOG_PATH": str(tmp_path / "logs"),
        "SMOKE_DUCKDB_PATH": str(database),
        "TZ": "UTC",
    }
    checksums = []
    for attempt in range(2):
        result = subprocess.run(
            [
                executable, "build", "--project-dir", str(project),
                "--target", "smoke", "--target-path", str(tmp_path / "target"),
            ],
            env=environment,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        with duckdb.connect(str(database), read_only=True) as connection:
            rows = connection.execute("SELECT n FROM platform_probe ORDER BY n").fetchall()
            assert rows == [(2,)]
            parquet = str(tmp_path / f"probe_{attempt}.parquet")
            connection.sql("SELECT n FROM platform_probe").write_parquet(parquet)
            assert connection.execute("SELECT n FROM read_parquet(?)", [parquet]).fetchall() == rows
        checksums.append(hashlib.sha256(json.dumps(rows).encode()).hexdigest())
    assert checksums[0] == checksums[1]
