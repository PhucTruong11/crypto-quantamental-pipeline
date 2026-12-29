"""Run from repo root with python -m infra.rehearsal.restore. Never replace a database."""
import argparse
import subprocess
import time
from uuid import uuid4

from src.load.tables import TABLE_SPECS

source = "crypto_quant_dev"


def sql(container, db, query):
    return subprocess.check_output(
        [*container, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "crypto_quant_reader", "-d", db],
        input=query, text=True,
    ).strip()


def fingerprint(container, db):
    queries = []
    for spec in TABLE_SPECS:
        key = ",".join(spec.pk) if spec.pk else "as_of_dt"  # Singleton ops_quality_summary
        queries.append(
            f"SELECT '{spec.name}', count(*), count(distinct ({key})), "
            f"md5(string_agg(md5(to_jsonb(t)::text), '' ORDER BY {key})) FROM serving.{spec.name} t"
        )
    queries.append("SELECT 'active', count(*), count(distinct scope), "
                   "md5(string_agg(release_id, ',' ORDER BY scope)) FROM serving.serving_releases WHERE is_current")
    rows = sql(container, db, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n" + "\nUNION ALL\n".join(queries) + ";\nCOMMIT;")
    result = {}
    for line in rows.splitlines():
        if line in ("BEGIN", "COMMIT"):
            continue
        name, count, keys, digest = line.split("|")
        if count != keys or not digest:
            raise ValueError(f"Empty or duplicate keys in {name}")
        result[name] = (int(count), digest)
    if len(result) != len(queries) or result["active"][0] != 4:
        raise ValueError("Incomplete Serving")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka", action="store_true")
    lab = "quant-p5d" if parser.parse_args().kafka else "quant-p4"
    container = ["docker", "exec", "-i", f"{lab}-warehouse-1"]
    if sql(container, source, "SHOW cluster_name;") != lab:
        raise RuntimeError("Unexpected target")
    before = fingerprint(container, source)
    target = "restore_" + uuid4().hex[:12]
    start = time.monotonic()
    subprocess.run([*container, "createdb", "-U", "postgres", "-O", "crypto_quant_owner", target], check=True)
    with subprocess.Popen([*container, "pg_dump", "-U", "crypto_quant_owner", "-Fc", source],
                          stdout=subprocess.PIPE) as dump:
        subprocess.run([*container, "pg_restore", "-U", "crypto_quant_owner", "-1", "-d", target],
                       stdin=dump.stdout, check=True)
        if dump.wait():
            raise RuntimeError("pg_dump failed")
    restored = time.monotonic()
    after = fingerprint(container, target)
    if before != after:
        raise RuntimeError(f"Restore mismatch in {target}")
    print(target, "dump + restore", round(restored - start, 2), "s, with checks", round(time.monotonic() - start, 2),
          "s", {name: n for name, (n, _) in after.items()})


if __name__ == "__main__":
    main()
