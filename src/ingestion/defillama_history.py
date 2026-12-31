"""Retrospective USD history for 90 closed UTC days plus 29 days of rolling inputs."""
import argparse
import gzip
import hashlib
import json
import os
import random
import shutil
import sys
import time
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from email.utils import parsedate_to_datetime
from urllib.parse import quote

import httpx
import ijson
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import ROOT, PipelineConfig
from src.common.lake_writer import atomic_write, json_bytes
from src.common.lock import project_write_lock
from src.common.rate_limit import TokenBucket
from src.providers.market import BASES

METRICS = ("tvl", "fees", "revenue")
MAPPING = ("chain_name", "tvl_slug", "fees_slug")
DAY = timedelta(days=1)

DEFAULT_RETRIES = 4
DEFAULT_RATE_PER_MINUTE = 60
DEFAULT_CONNECT_TIMEOUT = 10.0
DEFAULT_READ_TIMEOUT = 30.0
DEFAULT_WRITE_TIMEOUT = 10.0
DEFAULT_POOL_TIMEOUT = 10.0
MAX_BACKOFF_SECONDS = 30.0
MAX_RETRY_AFTER_SECONDS = 60.0
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})


def _log(event, **fields):
    record = {"ts": datetime.now(UTC).isoformat(), "event": event, **fields}
    print(json.dumps(record, ensure_ascii=False, default=str), file=sys.stderr, flush=True)


def _digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _verify(folder, seed):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    actual = {p.relative_to(folder).as_posix(): _digest(p) for p in folder.rglob("*")
              if p.is_file() and p.name != "manifest.json"}
    if actual != manifest or "history.parquet" not in actual or (folder / "universe.csv").read_text() != seed:
        raise ValueError(f"History checksum or universe mismatch: {folder.name}")


def _retry_delay(attempt, response=None):
    if response is not None:
        header = response.headers.get("Retry-After")
        if header:
            try:
                delay = max(0.0, float(header))
            except ValueError:
                delay = max(0.0, (parsedate_to_datetime(header) - datetime.now(UTC)).total_seconds())
            if delay > MAX_RETRY_AFTER_SECONDS:
                return None
            return delay
    return min(MAX_BACKOFF_SECONDS, float(2 ** attempt) + random.uniform(0.0, 0.5))


def _load_staged_raw(gz_path, expected_url, unavailable_allowed):
    meta_path = gz_path.with_suffix(".json")
    if not (gz_path.is_file() and meta_path.is_file()):
        gz_path.unlink(missing_ok=True)
        meta_path.unlink(missing_ok=True)
        return None
    try:
        meta = json.loads(meta_path.read_bytes())
        stored_url = meta.get("request_url", meta.get("url"))
        status = meta.get("status")
        expected_sha = meta.get("sha256")
        received_raw = meta.get("received_at")
        if stored_url != expected_url or not expected_sha or not received_raw:
            raise ValueError("stale metadata")
        if status == 200:
            unavailable = False
        elif status == 400 and unavailable_allowed:
            unavailable = True
        else:
            raise ValueError("unexpected status")
        if _digest(gz_path) != expected_sha:
            raise ValueError("sha256 mismatch")
        received = datetime.fromisoformat(received_raw)
        if received.tzinfo is None:
            received = received.replace(tzinfo=UTC)
        else:
            received = received.astimezone(UTC)
        return unavailable, received
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        gz_path.unlink(missing_ok=True)
        meta_path.unlink(missing_ok=True)
        return None


def _download_series(client, budget, gz_path, url, *, symbol, metric, unavailable_allowed, retries):
    meta_path = gz_path.with_suffix(".json")
    part_path = gz_path.with_name(gz_path.name + ".part")
    part_path.unlink(missing_ok=True)

    for attempt in range(retries + 1):
        budget.acquire()
        started = time.perf_counter()
        try:
            with client.stream("GET", url) as response:
                status = response.status_code
                if status in RETRYABLE_STATUSES:
                    if attempt < retries:
                        delay = _retry_delay(attempt, response)
                        if delay is None:
                            response.raise_for_status()
                        _log(
                            "defillama_history_retry",
                            symbol=symbol,
                            metric=metric,
                            attempt=attempt + 1,
                            max_retries=retries,
                            reason=f"http_{status}",
                            sleep_s=round(delay, 2),
                        )
                        time.sleep(delay)
                        continue
                    response.raise_for_status()

                unavailable = status == 400 and unavailable_allowed
                if not unavailable:
                    response.raise_for_status()

                with gzip.open(part_path, "wb", compresslevel=3) as f:
                    for block in response.iter_bytes(131072):
                        f.write(block)
                received = datetime.now(UTC)
                digest = _digest(part_path)
                os.replace(part_path, gz_path)
                atomic_write(
                    meta_path,
                    json_bytes({
                        "request_url": url,
                        "url": str(response.url),
                        "status": status,
                        "received_at": received,
                        "sha256": digest,
                    }),
                )
                elapsed_ms = round((time.perf_counter() - started) * 1000.0, 1)
                return unavailable, received, elapsed_ms
        except httpx.TransportError as exc:
            part_path.unlink(missing_ok=True)
            if attempt >= retries:
                raise
            delay = _retry_delay(attempt)
            _log(
                "defillama_history_retry",
                symbol=symbol,
                metric=metric,
                attempt=attempt + 1,
                max_retries=retries,
                reason=type(exc).__name__,
                sleep_s=round(delay, 2),
            )
            time.sleep(delay)
        except BaseException:
            part_path.unlink(missing_ok=True)
            raise


def _parse_series(path, asset, metric, slug, end):
    symbol = asset["symbol"]
    values = {}
    with gzip.open(path) as f:
        if metric != "tvl":
            body = json.load(f, parse_float=Decimal)
            canonical_ids = {body.get("slug"), body.get("id"), body.get("defillamaId")}
            if slug not in canonical_ids and f"parent#{slug}" not in canonical_ids:
                raise ValueError(f"Wrong protocol for {symbol} {metric}")
            pairs = body["totalDataChart"]
        elif asset["chain_name"]:
            pairs = ((r["date"], r["tvl"]) for r in ijson.items(f, "item"))
        else:
            pairs = ((r["date"], r["totalLiquidityUSD"]) for r in ijson.items(f, "tvl.item"))
        trailing_intraday = False
        for ts, value in pairs:
            if trailing_intraday:
                raise ValueError(f"Non-trailing intraday point: {symbol} {metric}")
            dt = datetime.fromtimestamp(ts, UTC).date()
            if not end - 119 * DAY <= dt < end:
                continue
            if ts % 86400:
                # DefiLlama appends one live intraday TVL tick at the end of the series;
                # if an indexer lags past 00:00 UTC, that trailing tick still carries (end - 1d).
                if metric == "tvl" and dt == end - DAY:
                    trailing_intraday = True
                    continue
                raise ValueError(f"Invalid UTC date or duplicate: {symbol} {metric} {dt}")
            if dt in values:
                raise ValueError(f"Invalid UTC date or duplicate: {symbol} {metric} {dt}")
            if value is not None and (type(value) not in (int, Decimal) or not Decimal(value).is_finite()
                                      or (metric != "revenue" and value < 0)):
                raise ValueError(f"Invalid value: {symbol} {metric} {dt}")
            values[dt] = None if value is None else Decimal(value)
    return values


def _series(client, budget, raw, asset, metric, end, absences, *, retries=DEFAULT_RETRIES):
    symbol = asset["symbol"]
    slug = (asset["chain_name"] or asset["tvl_slug"]) if metric == "tvl" else asset["fees_slug"]
    if not slug:
        return {}, "unmapped", None, False, ()
    name = quote(slug, safe="")
    if metric == "tvl":
        route = ("v2/historicalChainTvl/" if asset["chain_name"] else "protocol/") + name
    else:
        route = f"summary/fees/{name}?dataType=daily{metric.title()}"
    url = BASES["defillama"] + "/" + route
    path = raw / f"{symbol}-{metric}.gz"
    unavailable_allowed = absences.get(symbol, {}).get(metric, {}).get("selector") == slug

    cached = _load_staged_raw(path, url, unavailable_allowed)
    if cached is not None:
        unavailable, received = cached
        reused = True
    else:
        unavailable, received, _ = _download_series(
            client,
            budget,
            path,
            url,
            symbol=symbol,
            metric=metric,
            unavailable_allowed=unavailable_allowed,
            retries=retries,
        )
        reused = False

    expected_files = (path.name, path.with_suffix(".json").name)
    if unavailable:
        return {}, "unavailable", received, reused, expected_files

    values = _parse_series(path, asset, metric, slug, end)
    return values, "missing" if values else "empty", received, reused, expected_files


def capture(
    cfg,
    end,
    client,
    *,
    retries=DEFAULT_RETRIES,
    rate_per_minute=DEFAULT_RATE_PER_MINUTE,
):
    if end > datetime.now(UTC).date():
        raise ValueError("History cutoff includes an open UTC day")
    if retries < 0:
        raise ValueError("retries must be non-negative")
    root = cfg.lake_root / "history" / "defillama"
    root.mkdir(parents=True, exist_ok=True)
    target = root / str(end)
    seed = (ROOT / cfg.values["universe"]["seed_file"]).read_text(encoding="utf-8")
    if target.exists():
        _verify(target, seed)
        return target

    previous = root / str(end - DAY)
    old = {}
    if previous.is_dir():
        source = previous / "history.parquet"
        if _digest(source) != json.loads((previous / "manifest.json").read_bytes())["history.parquet"]:
            raise ValueError("Previous history checksum mismatch")
        old = {(r["symbol"], r["metric_date"]): r for r in pq.read_table(source).to_pylist()}

    budget = TokenBucket(rate_per_minute, capacity=1)
    absences = cfg.quality_policy["defillama_snapshot_absences"]
    staging_root = root / ".staging"
    stage = staging_root / str(end)
    raw = stage / "raw"
    raw.mkdir(parents=True, exist_ok=True)

    # Clean partial downloads and previous bundle artifacts while preserving verified raw checkpoints.
    for part in raw.glob("*.part"):
        part.unlink(missing_ok=True)
    for artifact in ("history.parquet", "universe.csv", "manifest.json"):
        (stage / artifact).unlink(missing_ok=True)

    started_all = time.perf_counter()
    rows = []
    expected_raw_names = set()
    total_reused = 0
    total_fetched = 0
    total_assets = len(cfg.universe)

    for idx, asset in enumerate(cfg.universe, start=1):
        asset_start = time.perf_counter()
        series = {}
        asset_reused = 0
        asset_fetched = 0
        for k in METRICS:
            values, reason, at, reused, files = _series(
                client, budget, raw, asset, k, end, absences, retries=retries
            )
            series[k] = (values, reason, at)
            expected_raw_names.update(files)
            if files:
                if reused:
                    asset_reused += 1
                    total_reused += 1
                else:
                    asset_fetched += 1
                    total_fetched += 1

        received = max((at for _, _, at in series.values() if at), default=None)
        mapping = {k: asset[k] or None for k in MAPPING}
        for i in range(119, 0, -1):
            dt = end - i * DAY
            prior = old.get((asset["symbol"], dt))
            # Keep the original observation and receipt time when rolling forward.
            if prior and all(prior[k] == mapping[k] for k in MAPPING):
                rows.append(prior)
                continue
            row = dict(symbol=asset["symbol"], metric_date=dt, _ingested_at=received, **mapping)
            for k, (values, reason, _) in series.items():
                value = values.get(dt)
                row[k + "_usd"] = value
                row[k + "_status"] = "ok" if value is not None else reason
            rows.append(row)

        _log(
            "defillama_history_asset",
            index=idx,
            total=total_assets,
            symbol=asset["symbol"],
            reused=asset_reused,
            fetched=asset_fetched,
            elapsed_ms=round((time.perf_counter() - asset_start) * 1000.0, 1),
        )

    for k in METRICS:
        if not any(r[k + "_usd"] is not None for r in rows if r["metric_date"] == end - DAY):
            raise ValueError(f"No {k} observations for {end - DAY}")

    # Drop any stale raw files left over from an earlier universe mapping before sealing manifest.
    for existing in list(raw.iterdir()):
        if existing.is_file() and existing.name not in expected_raw_names:
            existing.unlink(missing_ok=True)

    table = pa.Table.from_pylist(rows)
    pq.write_table(table, stage / "history.parquet", compression="zstd")
    (stage / "universe.csv").write_text(seed, encoding="utf-8")
    (stage / "manifest.json").write_bytes(json_bytes({
        p.relative_to(stage).as_posix(): _digest(p) for p in stage.rglob("*") if p.is_file()
    }))
    _verify(stage, seed)
    with project_write_lock(cfg.lake_root):
        if target.exists():
            _verify(target, seed)
            shutil.rmtree(stage, ignore_errors=True)
        else:
            stage.rename(target)
        try:
            staging_root.rmdir()
        except OSError:
            pass
    _log(
        "defillama_history_complete",
        end=str(end),
        rows=len(rows),
        reused_files=total_reused,
        fetched_files=total_fetched,
        elapsed_s=round(time.perf_counter() - started_all, 2),
    )
    return target


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--lake-uri", required=True)
    parser.add_argument("--retries", type=int, default=DEFAULT_RETRIES)
    parser.add_argument("--rate-per-minute", type=int, default=DEFAULT_RATE_PER_MINUTE)
    parser.add_argument("--read-timeout", type=float, default=DEFAULT_READ_TIMEOUT)
    args = parser.parse_args(argv)
    if args.retries < 0:
        parser.error("--retries must be non-negative")
    if args.rate_per_minute <= 0:
        parser.error("--rate-per-minute must be positive")
    if args.read_timeout <= 0:
        parser.error("--read-timeout must be positive")
    cfg = PipelineConfig.load(lake_uri=args.lake_uri)
    timeout = httpx.Timeout(
        connect=DEFAULT_CONNECT_TIMEOUT,
        read=args.read_timeout,
        write=DEFAULT_WRITE_TIMEOUT,
        pool=DEFAULT_POOL_TIMEOUT,
    )
    with httpx.Client(timeout=timeout) as client:
        print(
            capture(
                cfg,
                args.end,
                client,
                retries=args.retries,
                rate_per_minute=args.rate_per_minute,
            )
        )


if __name__ == "__main__":
    main()
