"""Compatibility CLI for the reusable market-data source implementation."""
import sys
from pathlib import Path

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.providers.market import (
    BASES,
    DAY,
    HOUR,
    ROOT,
    iso,
    json_text,
    decode_payload,
    Capture,
    ReplayCapture,
    fetch_candles,
    candle_profile,
    listing_coverage,
    mapped_rows,
    metric,
    fundamental_profile,
    reconcile,
    rollup_check,
    probe,
    write_report,
    main,
)

__all__ = ['BASES', 'DAY', 'HOUR', 'ROOT', 'iso', 'json_text', 'decode_payload', 'Capture', 'ReplayCapture', 'fetch_candles', 'candle_profile', 'listing_coverage', 'mapped_rows', 'metric', 'fundamental_profile', 'reconcile', 'rollup_check', 'probe', 'write_report', 'main']

if __name__ == "__main__":
    raise SystemExit(main())
