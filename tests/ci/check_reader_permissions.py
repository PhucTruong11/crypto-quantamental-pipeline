"""Exercise the runtime logins against the disposable CI PostgreSQL service."""

import os

from psycopg.errors import InsufficientPrivilege

from db import connect


def main():
    if (os.environ["PGHOST"], os.environ["PGPASSWORD"]) != (
        "127.0.0.1",
        "ci-owner-only",
    ):
        raise RuntimeError("This check requires the disposable CI database")

    with connect("owner") as owner:
        owner.execute("CREATE TABLE serving.ci_probe (id integer PRIMARY KEY)")
        owner.execute("INSERT INTO serving.ci_probe VALUES (1)")
        owner.execute("CREATE TABLE state.ci_probe (id integer)")

    os.environ["PGUSER"] = "crypto_quant_reader"
    os.environ["PGPASSWORD"] = "ci-reader-only"
    with connect("reader") as reader:
        assert reader.execute("SELECT id FROM serving.ci_probe").fetchall() == [(1,)]
        for statement in (
            "INSERT INTO serving.ci_probe VALUES (2)",
            "UPDATE serving.ci_probe SET id = 2",
            "DELETE FROM serving.ci_probe",
            "CREATE TABLE serving.ci_forbidden (id integer)",
            "SELECT * FROM state.ci_probe",
        ):
            try:
                reader.execute(statement)
            except InsufficientPrivilege:
                continue
            raise AssertionError(f"Reader unexpectedly allowed {statement}")
    print("PASS reader SELECT, denied writes, and private state schema")


if __name__ == "__main__":
    main()
