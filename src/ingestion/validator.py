"""Source-specific fields stay distinct; rejected rows retain their original payload."""
import json
from datetime import UTC, datetime, timedelta

from pydantic import TypeAdapter, ValidationError

from src.providers.market import DAY, HOUR, candle_profile, fundamental_profile, listing_coverage, mapped_rows
from src.common.lake_writer import business_values, json_bytes
from src.ingestion.schemas import METRICS, SIGNED_METRICS, Amount, CandleBar, SignedAmount

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
AMOUNT = TypeAdapter(Amount)
SIGNED_AMOUNT = TypeAdapter(SignedAmount)


def stamp(ms):
    return EPOCH + timedelta(milliseconds=ms)


def validate_candles(asset, venue, interval, records, start, end, listed_at=None, stale_hours=3):
    step = HOUR if interval == "1h" else DAY
    valid, rejected, dropped, source_times = {}, [], 0, []
    versions, conflicts = {}, set()
    for raw, record in records:
        try:
            if not isinstance(raw, list) or len(raw) != (12 if venue == "binance" else 9):
                raise ValueError("Unexpected source field count")
            ts = int(raw[0])
            received = datetime.fromisoformat(record["received_at"])
            if ts + step <= end and stamp(ts + step) <= received and (venue == "binance" or raw[8] == "1"):
                source_times.append(ts)
            if ts < start or ts >= end:
                continue
            if ts + step > end or (venue == "okx" and raw[8] != "1"):
                dropped += 1
                continue
            close_ms = int(raw[6]) if venue == "binance" else ts + step
            if (stamp(close_ms) >= received if venue == "binance" else stamp(close_ms) > received):
                dropped += 1
                continue
            if ts % step or (venue == "binance" and close_ms != ts + step - 1):
                raise ValueError("UTC boundary or source close time invariant")
            bar = CandleBar(symbol=asset["symbol"], venue=venue, interval=interval, bar_ts=stamp(ts),
                close_time=stamp(close_ms), open=raw[1], high=raw[2], low=raw[3], close=raw[4],
                volume=raw[5], quote_asset_volume=raw[7],
                number_of_trades=raw[8] if venue == "binance" else None,
                taker_buy_base_vol=raw[9] if venue == "binance" else None,
                taker_buy_quote_vol=raw[10] if venue == "binance" else None,
                volume_ccy=raw[6] if venue == "okx" else None,
                raw_fields_json=json_bytes(raw).decode())
            row = bar.model_dump() | {"_ingested_at": received, "_run_id": record["run_id"],
                "_body_sha256": record["body_sha256"], "_raw_file": record["business_raw_file"]}
            versions.setdefault(ts, []).append((raw, record["business_raw_file"]))
            if ts in valid and business_values(row) != business_values(valid[ts]):
                conflicts.add(ts)
            if ts not in valid or received > valid[ts]["_ingested_at"]:
                valid[ts] = row
        except (ValueError, TypeError, IndexError, ValidationError) as exc:
            rejected.append({"symbol": asset["symbol"], "raw": raw, "reason": str(exc),
                             "raw_file": record["business_raw_file"]})
    # Remove the entire ambiguous key, including prior identical copies (A, A, B).
    for ts in sorted(conflicts):
        del valid[ts]
        rejected.extend({"symbol": asset["symbol"], "raw": raw, "reason": "Conflicting duplicate candle",
                         "raw_file": path} for raw, path in versions[ts])
    profile, _ = candle_profile([raw for raw, _ in records], venue, interval, start, end)
    # Profile counts cover source shape; publication coverage covers the stricter Bronze contract.
    expected_start = max(start, int(listed_at) // step * step) if listed_at else start
    expected = set(range(min(end, expected_start), end, step))
    if venue == "okx" or listed_at:
        profile = listing_coverage(profile, {t: {} for t in valid}, start, end, listed_at, step=step)
    gap = sorted(expected - valid.keys())
    stale = bool(source_times) and (end - step - max(source_times)) > stale_hours * HOUR
    is_gap_only = bool(gap) and not rejected and not stale
    profile |= {
        "bronze_rows": len(valid),
        "quarantined_rows": len(rejected),
        "dropped_unclosed": dropped,
        "unexpected_gap_count": len(gap),
        "missing_bar_ts": [stamp(t).isoformat() for t in gap],
        "is_gap_only": is_gap_only,
        "is_stale": stale,
        "publication_status": "stale" if stale else ("error" if rejected or gap else ("ok" if valid else "empty")),
    }
    if stale:
        profile["bronze_rows"] = 0
    return [] if stale else list(valid.values()), rejected, profile


def fundamental_row(asset, bulk, provenance, policy):
    metrics = fundamental_profile(asset, bulk["protocols"], bulk["chains"], bulk["fees"], bulk["revenue"],
        policy.get("defillama_snapshot_absences", {}).get(asset["symbol"], {}))
    received = max(datetime.fromisoformat(r["received_at"]) for r in provenance.values())
    metadata = {}
    for name, rows in bulk.items():
        selector = asset["chain_name"] if name == "chains" else (asset["tvl_slug"] if name == "protocols" else asset["fees_slug"])
        metadata[name] = [{k: r[k] for k in ["id", "slug", "name", "category", "parentProtocol", "mcap", "wrongLiquidity", "misrepresentedTokens"] if k in r}
                          for r in mapped_rows(rows, selector, chain=name == "chains")]
    row = {"symbol": asset["symbol"], "snapshot_dt": received.date(), "sector": asset["sector"],
           **{k: (SIGNED_AMOUNT if k in SIGNED_METRICS else AMOUNT).validate_python(metrics[k]["value"])
              if metrics[k]["value"] is not None else None for k in METRICS},
           "tvl_source_kind": "chain" if asset["chain_name"] else ("protocol" if asset["tvl_slug"] else "none"),
           "metrics_json": json.dumps(metrics, sort_keys=True), "source_metadata_json": json_bytes(metadata).decode(),
           "_ingested_at": received, "_run_id": next(iter(provenance.values()))["run_id"],
           "_body_sha256": json_bytes({k: r["body_sha256"] for k, r in provenance.items()}).decode(),
           "_raw_file": json_bytes({k: r["business_raw_file"] for k, r in provenance.items()}).decode()}
    return row, metrics
