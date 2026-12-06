"""Content-addressed rosters; observation time belongs to the selection history."""
import hashlib
import re

from src.common.lake_writer import atomic_write, json_bytes


def build_snapshot(assets, expected_size=None):
    if not assets or (expected_size is not None and len(assets) != expected_size):
        raise ValueError("Invalid universe size")
    names = [a.get("symbol", "") for a in assets]
    if len(set(names)) != len(names):
        raise ValueError("Invalid universe: duplicate symbol")
    if any(not re.fullmatch(r"[A-Z0-9]{1,24}", name) for name in names):
        raise ValueError("Invalid universe symbol")
    body = {"format_version": 1, "assets": sorted([dict(a) for a in assets], key=lambda a: a["symbol"])}
    version = "uv1_" + hashlib.sha256(json_bytes(body)).hexdigest()
    return body | {"version": version, "asset_count": len(assets)}


def context_snapshot(context):
    assets = context["universe"]
    snapshot = context.get("universe_snapshot") or build_snapshot(assets)
    if build_snapshot(snapshot["assets"]) != snapshot:
        raise ValueError("Universe snapshot checksum mismatch")
    if context.get("universe_version", snapshot["version"]) != snapshot["version"]:
        raise ValueError("Universe snapshot version mismatch")
    members = {a["symbol"]: a for a in snapshot["assets"]}
    if not assets or len({a["symbol"] for a in assets}) != len(assets):
        raise ValueError("Invalid run universe")
    if any(members.get(a["symbol"]) != a for a in assets):
        raise ValueError("Run mapping differs from universe snapshot")
    return snapshot


def save_snapshot(root, snapshot):
    path = root / "universe" / "versions" / f"{snapshot['version']}.json"
    body = json_bytes(snapshot)
    if path.exists():
        if path.read_bytes() != body:
            raise ValueError("Immutable universe snapshot collision")
    else:
        atomic_write(path, body)
    return str(path.relative_to(root))


def membership_changes(previous, current, seen):
    entered = set(current) - set(previous)
    return {"new_symbols": sorted(entered - set(seen)),
            "removed_symbols": sorted(set(previous) - set(current)),
            "returning_symbols": sorted(entered & set(seen))}
