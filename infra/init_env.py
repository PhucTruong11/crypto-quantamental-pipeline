"""Initialize only missing project-local files, preserving credentials on repeat runs."""
import os
from pathlib import Path
import secrets
import tempfile

root = Path(__file__).resolve().parents[1]
private = root / ".local"
for directory in (private / "lake/gold_export", private / "duckdb"):
    directory.mkdir(parents=True, exist_ok=True)


def create(path, content):
    if path.exists():
        return
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp.write(content)
    try:
        if os.name == "nt":
            os.rename(temp.name, path)  # Windows refuses to replace an existing destination.
        else:
            os.link(temp.name, path)
    except FileExistsError:
        pass
    finally:
        Path(temp.name).unlink(missing_ok=True)


create(root / ".env", (root / ".env.example").read_bytes())
for role in ("owner", "reader"):
    content = (f"PGHOST=warehouse-laplaptech\nPGPORT=5432\nPGDATABASE=crypto_quant_dev\n"
               f"PGUSER=crypto_quant_{role}\nPGPASSWORD={secrets.token_urlsafe(32)}\n")
    create(private / f"{role}.env", content.encode())
