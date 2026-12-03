"""Export complete archived source fields for manual review, without API calls."""

import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path

from scripts.probe_market_apis import DAY, HOUR, ReplayCapture, candle_profile, iso, json_text, mapped_rows

BINANCE_FIELDS = ["open_time_ms", "open", "high", "low", "close", "base_volume",
                  "close_time_ms", "quote_asset_volume", "number_of_trades",
                  "taker_buy_base_volume", "taker_buy_quote_volume", "unused"]
OKX_FIELDS = ["open_time_ms", "open", "high", "low", "close", "base_volume",
              "volume_ccy", "quote_asset_volume", "confirm"]


def write_csv(path, rows):
    fields = list(dict.fromkeys(k for row in rows for k in row)) or ["asset_symbol"]
    with path.open("x", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (list, dict)) else v
                             for k, v in row.items()})


def provenance(record):
    return {"received_at": record["received_at"], "body_sha256": record["body_sha256"],
            "raw_file": record["file"]}


def export_review(folder):
    context = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
    archive = ReplayCapture(folder)
    manifest = [json.loads(line) for line in (folder / "manifest.jsonl").read_text().splitlines()]
    for record in manifest:
        body = gzip.decompress((folder / record["file"]).read_bytes())
        if hashlib.sha256(body).hexdigest() != record["body_sha256"]:
            raise ValueError(f"checksum mismatch for {record['label']}")
    datasets = {name: [] for name in ["binance_1h", "binance_1d", "okx_1d", "defillama_metrics",
                                     "defillama_protocols", "defillama_chains", "defillama_fees", "defillama_revenue"]}
    bulk = {}
    for source in ["protocols", "chains", "fees", "revenue"]:
        record = archive.records[f"defillama/{source}"]
        payload = archive.get(record["label"], record["url"])
        bulk[source] = (payload["protocols"] if isinstance(payload, dict) else payload, record)
    for asset in context["universe"]:
        symbol = asset["symbol"]
        for venue, interval, key in [("binance", "1h", "binance_symbol"),
                                      ("binance", "1d", "binance_symbol"), ("okx", "1d", "okx_inst_id")]:
            records = [r for label, r in archive.records.items() if label.startswith(f"{venue}/{asset[key]}/{interval}/")]
            if not records:
                continue
            raw = []
            for record in records:
                payload = archive.get(record["label"], record["url"])
                raw.extend((row, record) for row in (payload if venue == "binance" else payload["data"]))
            start, end = context["windows"][interval]
            profile, valid = candle_profile([row for row, _ in raw], venue, interval, start, end)
            if profile["invalid_rows"] or profile["duplicate_keys"]:
                raise ValueError(f"{symbol} {venue}/{interval}: inspect invalid or duplicate Raw before export")
            for row, record in sorted(raw, key=lambda x: int(x[0][0])):
                ts = int(row[0])
                if ts not in valid:
                    continue
                values = {"asset_symbol": symbol, "venue": venue, "interval": interval,
                          "bar_ts_utc": iso(ts), "interval_end_utc": iso(ts + (HOUR if interval == "1h" else DAY)),
                          **dict(zip(BINANCE_FIELDS if venue == "binance" else OKX_FIELDS, row, strict=True)),
                          **provenance(record)}
                datasets[f"{venue}_{interval}"].append(values)
        for source, (rows, record) in bulk.items():
            selector = asset["chain_name"] if source == "chains" else (asset["tvl_slug"] if source == "protocols" else asset["fees_slug"])
            for row in mapped_rows(rows, selector, chain=source == "chains"):
                datasets[f"defillama_{source}"].append({**row, "asset_symbol": symbol, **provenance(record)})
        for name, metric in report["assets"][symbol]["fundamentals"].items():
            source = ("chains" if asset["chain_name"] else "protocols") if name == "tvl_usd" else name.split("_")[0]
            datasets["defillama_metrics"].append({"asset_symbol": symbol, "metric": name,
                                                 **metric, **provenance(bulk[source][1])})
    output = folder / "review"
    output.mkdir(exist_ok=False)
    for name, rows in datasets.items():
        write_csv(output / f"{name}.csv", rows)
    summary = {"symbols": [a["symbol"] for a in context["universe"]],
               "windows": context["windows"], "verified_response_checksums": len(manifest),
               "rows": {f"{k}.csv": len(v) for k, v in datasets.items()},
               "scope": "Manual review exports; no Bronze or watermark publication"}
    (output / "summary.json").write_text(json_text(summary) + "\n", encoding="utf-8")
    lines = ["# Dữ liệu API để kiểm tra", "", "Mã: " + ", ".join(summary["symbols"]), "",
             "Giá và volume giữ nguyên các chữ số từ response; Raw và SHA-256 là bằng chứng gốc.",
             "Các cột số trade và taker buy được giữ ở cả Binance 1h và 1d. Cột unused là trường dự phòng của nguồn.",
             "Snapshot DefiLlama là tại thời điểm received_at, TVL/fees/revenue giữ riêng. Ô total trống kèm trạng thái thiếu không có nghĩa là 0.",
             "Các file bulk export chỉ chứa thành phần khớp selector của những mã được chọn, giữ mọi trường nguồn có trong response.", "",
             "| File | Số dòng |", "|---|---:|"]
    lines += [f"| [{name}]({name}) | {count} |" for name, count in summary["rows"].items()]
    lines += ["", "Đây là gói khảo sát để duyệt. Bronze merge, watermark và crash recovery thuộc bước ingestion tiếp theo.", ""]
    (output / "README.md").write_text("\n".join(lines), encoding="utf-8")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    print(json_text(export_review(args.archive)))


if __name__ == "__main__":
    main()
