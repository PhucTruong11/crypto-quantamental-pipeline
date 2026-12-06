from dataclasses import replace

import pytest

from src.common.config import PipelineConfig
from src.ingestion.universe import build_snapshot, context_snapshot, membership_changes, save_snapshot


def test_version_is_content_based_and_subset_keeps_full_50():
    cfg = PipelineConfig.load("BTC")
    snapshot = cfg.universe_snapshot
    assert snapshot["asset_count"] == 50 and len(cfg.universe) == 1
    assert build_snapshot(list(reversed(snapshot["assets"]))) == snapshot
    changed = [a.copy() for a in snapshot["assets"]]
    changed[0]["sector"] = "different"
    assert build_snapshot(changed)["version"] != snapshot["version"]


def test_reject_incomplete_duplicate_or_tampered_universe():
    assets = PipelineConfig.load().universe
    with pytest.raises(ValueError, match="size"):
        build_snapshot(assets[:-1], expected_size=50)
    with pytest.raises(ValueError, match="duplicate"):
        build_snapshot(assets[:-1] + [assets[0]])
    snapshot = build_snapshot(assets)
    snapshot["assets"][0]["sector"] = "tampered"
    with pytest.raises(ValueError, match="snapshot"):
        context_snapshot({"universe": assets, "universe_snapshot": snapshot})


def test_new_removed_and_returning_are_distinct():
    assert membership_changes({"BTC"}, {"ETH"}, {"BTC"}) == {
        "new_symbols": ["ETH"], "removed_symbols": ["BTC"], "returning_symbols": []}
    assert membership_changes({"ETH"}, {"BTC"}, {"BTC", "ETH"}) == {
        "new_symbols": [], "removed_symbols": ["ETH"], "returning_symbols": ["BTC"]}


def test_snapshot_file_is_immutable_and_reused(tmp_path):
    snapshot = PipelineConfig.load().universe_snapshot
    first = save_snapshot(tmp_path, snapshot)
    assert save_snapshot(tmp_path, snapshot) == first
    assert len(list((tmp_path / "universe/versions").glob("*.json"))) == 1
    (tmp_path / first).write_bytes(b"tampered")
    with pytest.raises(ValueError, match="collision"):
        save_snapshot(tmp_path, snapshot)
    assert (tmp_path / first).read_bytes() == b"tampered"


def test_context_subset_cannot_change_mapping_or_escape_snapshot():
    cfg = PipelineConfig.load("BTC")
    context = {"universe": cfg.universe, "universe_snapshot": cfg.universe_snapshot,
               "universe_version": cfg.universe_snapshot["version"]}
    assert context_snapshot(context) == cfg.universe_snapshot
    changed = replace(cfg, universe=[cfg.universe[0] | {"sector": "changed"}])
    with pytest.raises(ValueError, match="mapping"):
        context_snapshot(context | {"universe": changed.universe})


def test_archived_inactive_symbol_does_not_depend_on_current_seed(tmp_path, monkeypatch):
    btc = PipelineConfig.load("BTC").universe
    (tmp_path / "config").mkdir()
    import src.common.config as config_module
    for name in ["pipeline.yaml", "source_quality.yaml"]:
        (tmp_path / "config" / name).write_bytes((config_module.ROOT / "config" / name).read_bytes())
    monkeypatch.setattr(config_module, "ROOT", tmp_path)
    # The current seed is deliberately absent: only the archived roster may be used.
    cfg = PipelineConfig.load("BTC", archived_universe=btc)
    assert cfg.universe == btc and cfg.universe_snapshot["asset_count"] == 1
    with pytest.raises(ValueError, match="Unknown"):
        PipelineConfig.load("ETH", archived_universe=btc)
