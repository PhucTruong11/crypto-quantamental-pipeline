import csv
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_pipeline_yaml_has_required_phase1a_settings():
    config_path = REPO_ROOT / "config" / "pipeline.yaml"
    data = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    assert data["universe"]["size"] == 50
    assert data["universe"]["smoke_symbols"] == ["BTC", "ETH", "SOL", "AAVE", "UNI"]
    assert data["schedule"]["tz"] == "UTC"
    assert data["providers"]["max_workers"] == 6
    assert data["providers"]["rate_limit_weight_per_min"] <= 1200
    assert data["providers"]["defillama_mode"] == "bulk_only"
    assert data["windows"]["hourly_lookback_hours"] == 3
    assert data["windows"]["daily_lookback_days"] == 5
    assert data["thresholds"]["tick_min_symbols_pct"] == 90


def test_dim_asset_universe_has_50_curated_active_symbols():
    seed_path = REPO_ROOT / "dbt" / "seeds" / "dim_asset_universe.csv"
    with seed_path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))

    assert len(rows) == 50
    symbols = [row["symbol"] for row in rows]
    assert len(set(symbols)) == 50
    assert {"BTC", "ETH", "SOL", "AAVE", "UNI"}.issubset(symbols)
    # Delisted/rebranded symbols discovered during spike must stay out of active universe.
    assert {"MATIC", "MKR", "TON", "MNT"}.isdisjoint(symbols)

    sectors = {row["sector"] for row in rows}
    assert sectors == {"Layer1", "DeFi", "Layer2", "Infra", "Pay/Meme"}
    assert all(row["is_active"] == "true" for row in rows)
    assert all(row["binance_symbol"].endswith("USDT") for row in rows)
