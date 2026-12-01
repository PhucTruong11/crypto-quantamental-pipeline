"""Provision only crypto_quant_dev and its two scoped logins on the existing warehouse."""
from base64 import b64encode
import hashlib
import hmac
from pathlib import Path
import secrets
import subprocess

private = Path(__file__).resolve().parents[1] / ".local"
warehouse = "airflow-platform-warehouse-laplaptech-1"
database = "crypto_quant_dev"


def psql(sql, db="postgres", role="laplaptech", password=None):
    args = ["docker", "exec", "-i", warehouse]
    if password is None:
        args += ["psql", "-XAtw", "-v", "ON_ERROR_STOP=1", "-U", role, "-d", db]
    else:
        args += ["sh", "-c", 'IFS= read -r PGPASSWORD; export PGPASSWORD; exec psql -XAtw -v ON_ERROR_STOP=1 -h 127.0.0.1 -U "$1" -d "$2"', "psql", role, db]
        sql = password + "\n" + sql
    return subprocess.run(args, input=sql+"\n", text=True, stdout=subprocess.PIPE, check=True).stdout.strip()


def verifier(password):
    salt = secrets.token_bytes(16)
    key = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, 4096)

    def encode(value):
        return b64encode(value).decode()

    stored = hashlib.sha256(hmac.digest(key, b"Client Key", "sha256")).digest()
    server = hmac.digest(key, b"Server Key", "sha256")
    return f"SCRAM-SHA-256$4096:{encode(salt)}${encode(stored)}:{encode(server)}"


roles = {}
owner = psql("SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname='crypto_quant_dev';")
if owner and owner != "crypto_quant_owner":
    raise SystemExit("Database name already belongs to another owner")
for kind in ("owner", "reader"):
    role = "crypto_quant_" + kind
    config = dict(line.split("=", 1) for line in (private / (kind + ".env")).read_text().splitlines())
    if (config["PGDATABASE"], config["PGUSER"]) != (database, role):
        raise SystemExit("Unexpected project credentials")
    password = config["PGPASSWORD"]
    safe = psql(f"SELECT rolcanlogin AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls) AND NOT EXISTS (SELECT 1 FROM pg_auth_members WHERE member=r.oid) FROM pg_roles r WHERE rolname='{role}';")
    if safe:
        if safe != "t" or psql("SELECT current_user;", database if owner else "postgres", role, password) != role:
            raise SystemExit("Existing login does not match project credentials")
    else:
        psql(f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {6 if kind == 'owner' else 2} PASSWORD '{verifier(password)}';")
    roles[kind] = password
if not owner:
    psql("CREATE DATABASE crypto_quant_dev OWNER crypto_quant_owner TEMPLATE template0;")
psql("""BEGIN;
REVOKE ALL ON DATABASE crypto_quant_dev FROM PUBLIC;
GRANT CONNECT ON DATABASE crypto_quant_dev TO crypto_quant_reader;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SET LOCAL ROLE crypto_quant_owner;
CREATE SCHEMA IF NOT EXISTS state AUTHORIZATION crypto_quant_owner;
CREATE SCHEMA IF NOT EXISTS serving AUTHORIZATION crypto_quant_owner;
REVOKE ALL ON SCHEMA state, serving FROM PUBLIC;
GRANT USAGE ON SCHEMA serving TO crypto_quant_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO crypto_quant_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO crypto_quant_reader;
COMMIT;""", database)
assert psql("SELECT current_user, has_schema_privilege('state','CREATE'), has_schema_privilege('serving','CREATE');",database,"crypto_quant_owner",roles["owner"]) == "crypto_quant_owner|t|t"
assert psql("SELECT current_user, has_schema_privilege('state','USAGE'), has_schema_privilege('serving','USAGE'), has_schema_privilege('serving','CREATE');",database,"crypto_quant_reader",roles["reader"]) == "crypto_quant_reader|f|t|f"
print("PASS crypto_quant_dev: owner and SELECT-only serving reader authenticated via TCP")
