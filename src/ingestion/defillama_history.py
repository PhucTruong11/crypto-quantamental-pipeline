"""Retrospective USD history for 90 closed UTC days plus 29 days of rolling inputs."""
import argparse
import gzip
import hashlib
import json
import tempfile
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote

import httpx
import ijson
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import ROOT, PipelineConfig
from src.common.lake_writer import json_bytes
from src.common.lock import project_write_lock
from src.common.rate_limit import TokenBucket
from src.providers.market import BASES

METRICS = ("tvl", "fees", "revenue")
MAPPING = ("chain_name", "tvl_slug", "fees_slug")
DAY = timedelta(days=1)


def _digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _verify(folder, seed):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    actual = {p.relative_to(folder).as_posix(): _digest(p) for p in folder.rglob("*")
              if p.is_file() and p.name != "manifest.json"}
    if actual != manifest or "history.parquet" not in actual or (folder / "universe.csv").read_text() != seed:
        raise ValueError(f"History checksum or universe mismatch: {folder.name}")


def _series(client, budget, raw, asset, metric, end, absences):
    symbol = asset["symbol"]
    slug = (asset["chain_name"] or asset["tvl_slug"]) if metric == "tvl" else asset["fees_slug"]
    if not slug:
        return {}, "unmapped", None
    name = quote(slug, safe="")
    if metric == "tvl":
        route = ("v2/historicalChainTvl/" if asset["chain_name"] else "protocol/") + name
    else:
        route = f"summary/fees/{name}?dataType=daily{metric.title()}"
    path = raw / f"{symbol}-{metric}.gz"
    budget.acquire()
    with client.stream("GET", BASES["defillama"] + "/" + route) as response:
        unavailable = (response.status_code == 400 and
                       absences.get(symbol, {}).get(metric, {}).get("selector") == slug)
        if not unavailable:
            response.raise_for_status()
        with gzip.open(path, "wb", compresslevel=3) as f:
            for block in response.iter_bytes(131072):
                f.write(block)
        received = datetime.now(UTC)
        path.with_suffix(".json").write_bytes(json_bytes({
            "url": str(response.url), "status": response.status_code,
            "received_at": received, "sha256": _digest(path),
        }))
    if unavailable:
        return {}, "unavailable", received

    values = {}
    with gzip.open(path) as f:
        if metric != "tvl":
            body = json.load(f, parse_float=Decimal)
            if body["slug"] != slug:
                raise ValueError(f"Wrong protocol for {symbol} {metric}")
            pairs = body["totalDataChart"]
        elif asset["chain_name"]:
            pairs = ((r["date"], r["tvl"]) for r in ijson.items(f, "item"))
        else:
            pairs = ((r["date"], r["totalLiquidityUSD"]) for r in ijson.items(f, "tvl.item"))
        for ts, value in pairs:
            dt = datetime.fromtimestamp(ts, UTC).date()
            if not end - 119 * DAY <= dt < end:
                continue
            if ts % 86400 or dt in values:
                raise ValueError(f"Invalid UTC date or duplicate: {symbol} {metric} {dt}")
            if value is not None and (type(value) not in (int, Decimal) or not Decimal(value).is_finite()
                                      or (metric != "revenue" and value < 0)):
                raise ValueError(f"Invalid value: {symbol} {metric} {dt}")
            values[dt] = None if value is None else Decimal(value)
    return values, "missing" if values else "empty", received


def capture(cfg, end, client):
    if end > datetime.now(UTC).date():
        raise ValueError("History cutoff includes an open UTC day")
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

    budget = TokenBucket(120, capacity=1)
    absences = cfg.quality_policy["defillama_snapshot_absences"]
    with tempfile.TemporaryDirectory(dir=root, prefix=".pending-") as tmp:
        stage = Path(tmp) / "data"
        raw = stage / "raw"
        raw.mkdir(parents=True)
        rows = []
        for asset in cfg.universe:
            series = {k: _series(client, budget, raw, asset, k, end, absences) for k in METRICS}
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
        for k in METRICS:
            if not any(r[k + "_usd"] is not None for r in rows if r["metric_date"] == end - DAY):
                raise ValueError(f"No {k} observations for {end - DAY}")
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
            else:
                stage.rename(target)
    return target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--lake-uri", required=True)
    args = parser.parse_args()
    cfg = PipelineConfig.load(lake_uri=args.lake_uri)
    with httpx.Client(timeout=90) as client:
        print(capture(cfg, args.end, client))


if __name__ == "__main__":
    main()
