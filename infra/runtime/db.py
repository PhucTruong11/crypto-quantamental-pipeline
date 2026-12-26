import os
from pathlib import Path

import psycopg


def connect(role):
    if role not in {"owner", "reader"}:
        raise RuntimeError("Unexpected project database or role")
    # CLI secrets arrive through env_file. Airflow mounts the matching role file read-only.
    values = {}
    path = Path(f"/run/crypto/{role}.env")
    if path.is_file():
        values = dict(line.split("=", 1) for line in path.read_text().splitlines() if line)
    settings = {**values, **os.environ}
    database = "crypto_quant_dev"
    user = f"crypto_quant_{role}"
    if settings.get("PGDATABASE") != database or settings.get("PGUSER") != user:
        raise RuntimeError("Unexpected project database or role")
    conn = psycopg.connect(host=settings["PGHOST"], port=settings["PGPORT"],
                           dbname=database, user=user, password=settings["PGPASSWORD"],
                           connect_timeout=5, autocommit=True)
    identity = conn.execute(
        "SELECT current_database(), current_user, rolsuper OR rolcreatedb OR rolcreaterole "
        "OR rolreplication OR rolbypassrls FROM pg_roles WHERE rolname=current_user"
    ).fetchone()
    if identity != (database, user, False):
        conn.close()
        raise RuntimeError("Warehouse identity check failed")
    return conn
