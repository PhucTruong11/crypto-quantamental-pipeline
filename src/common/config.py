"""Validated local configuration; credentials remain in the runtime environment."""
import csv
import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

import yaml

ROOT = Path(__file__).resolve().parents[2]


def identifier(value):
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,39}", value):
        raise ValueError("Invalid state identifier")
    return value


def lake_path(uri):
    parsed = urlparse(str(uri))
    if parsed.scheme and parsed.scheme != "file" and len(parsed.scheme) != 1:
        raise ValueError("This release supports local file lakes only")
    if parsed.scheme == "file":
        if parsed.netloc:
            raise ValueError("Remote file authority is not supported")
        path = unquote(parsed.path)
        if re.match(r"^/[A-Za-z]:/", path):
            path = path[1:]
        return Path(path).resolve()
    return Path(uri).resolve()


@dataclass(frozen=True)
class PipelineConfig:
    values: dict
    universe: list[dict]
    quality_policy: dict
    lake_root: Path
    state_prefix: str = ""
    universe_snapshot: dict | None = None

    @classmethod
    def load(cls, symbols=None, lake_uri=None, state_prefix="", archived_universe=None):
        from src.ingestion.universe import build_snapshot

        cfg = yaml.safe_load((ROOT / "config/pipeline.yaml").read_text(encoding="utf-8"))
        if archived_universe is None:
            with (ROOT / cfg["universe"]["seed_file"]).open(encoding="utf-8", newline="") as handle:
                assets = [r for r in csv.DictReader(handle) if r["is_active"] == "true"]
        else:
            assets = archived_universe
        snapshot = build_snapshot(assets, cfg["universe"]["size"] if archived_universe is None else None)
        names = [a["symbol"] for a in assets]
        selected = set(symbols.split(",")) if symbols else set(names)
        if selected - set(names):
            raise ValueError("Unknown symbols: " + ",".join(sorted(selected - set(names))))
        assets = [a for a in assets if a["symbol"] in selected]
        if not assets or not 1 <= cfg["providers"]["max_workers"] <= 6:
            raise ValueError("Invalid universe or worker budget")
        if state_prefix:
            identifier(state_prefix)
        policy = yaml.safe_load((ROOT / "config/source_quality.yaml").read_text(encoding="utf-8"))
        return cls(cfg, assets, policy, lake_path(lake_uri or os.getenv("LAKE_URI", ".local/lake")), state_prefix, snapshot)
