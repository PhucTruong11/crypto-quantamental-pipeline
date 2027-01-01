"""Read bounded Serving aggregates only. The exporter never needs a Docker socket."""
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from infra.runtime.db import connect


def collect():
    with connect("reader") as conn:
        conn.execute("SET statement_timeout = '3s'")
        rows = conn.execute("""
            SELECT fresh_series, warn_series, stale_series, not_configured_series,
                   okx_outliers_total, extract(epoch FROM evaluated_at_utc),
                   extract(epoch FROM published_at)
            FROM serving.ops_quality_summary
            ORDER BY published_at DESC LIMIT 1
        """).fetchone()
        if not rows:
            raise ValueError("Missing Ops snapshot")
        names = ("fresh", "warn", "stale", "not_configured", "outliers",
                 "evaluation_timestamp_seconds", "publish_timestamp_seconds")
        values = [f"quant_{key} {float(value)}" for key, value in zip(names, rows, strict=True)]
        for scope, stamp, failed in conn.execute("""
            SELECT scope,
                   extract(epoch FROM max(as_of_utc) FILTER (WHERE is_current AND status = 'PUBLISHED')),
                   max(created_at) FILTER (WHERE status = 'FAILED') >
                       coalesce(max(published_at), '-infinity'::timestamptz)
            FROM serving.serving_releases
            WHERE scope IN ('hourly', 'daily', 'ops', 'history')
            GROUP BY scope
        """):
            values.append(f'quant_publish_failed{{scope="{scope}"}} {int(bool(failed))}')
            if stamp is not None:
                values.append(f'quant_release_timestamp_seconds{{scope="{scope}"}} {float(stamp)}')
        if bool((conn.execute("SELECT to_regclass('serving.release_health') IS NOT NULL").fetchone() or (False,))[0]):
            for scope, health, cov in conn.execute("""
                SELECT scope, publish_health, coverage_summary
                FROM serving.release_health
                WHERE is_current AND status = 'PUBLISHED'
                  AND scope IN ('hourly', 'daily', 'ops', 'history')
            """):
                values.append(f'quant_release_degraded{{scope="{scope}"}} {int(health == "DEGRADED")}')
                pct = cov.get("coverage_pct") if isinstance(cov, dict) else None
                ratio = (float(pct) / 100.0) if pct is not None else 1.0
                values.append(f'quant_release_coverage_ratio{{scope="{scope}"}} {ratio:.6f}')
        if bool((conn.execute("SELECT to_regclass('serving.ingestion_health') IS NOT NULL").fetchone() or (False,))[0]):
            ih = conn.execute("""
                SELECT latest_coverage_pct, open_gaps_total, open_gaps_over_3h,
                       open_gaps_over_6h, open_gaps_over_24h, manual_review_gaps, resolved_gaps_24h
                FROM serving.ingestion_health LIMIT 1
            """).fetchone()
            if ih:
                if ih[0] is not None:
                    values.append(f"quant_ingestion_coverage_ratio {float(ih[0]) / 100.0:.6f}")
                gap_names = (
                    "open_gaps_total", "open_gaps_over_3h", "open_gaps_over_6h",
                    "open_gaps_over_24h", "manual_review_gaps", "resolved_gaps_24h",
                )
                for key, count in zip(gap_names, ih[1:], strict=True):
                    values.append(f"quant_{key} {int(count)}")
        if conn.execute("SELECT to_regclass('serving.option_chain') IS NOT NULL").fetchone()[0]:
            for symbol, slot, size in conn.execute("""
                SELECT currency, extract(epoch FROM min(snapshot_hour)), count(*)
                FROM serving.option_chain WHERE currency IN ('BTC', 'ETH')
                GROUP BY currency
            """):
                values.append(f'quant_options_slot_seconds{{currency="{symbol}"}} {float(slot)}')
                values.append(f'quant_options_contracts{{currency="{symbol}"}} {int(size)}')
    for period in ("hourly", "daily"):
        path = Path("/metrics") / f"{period}.json"
        if path.is_file():
            job = json.loads(path.read_text())
            for field, metric in (("duration", "duration_seconds"), ("success", "success"),
                                  ("ended", "end_timestamp_seconds")):
                values.append(f'quant_cli_{metric}{{dag="{period}"}} {float(job[field])}')
    sample = Path("/metrics/resources.json")
    if sample.is_file():
        stats = json.loads(sample.read_text())
        if 0 <= time.time() - stats["timestamp"] <= 30:
            values.append(f'quant_compact_cpu_cores {float(stats["cores"])}')
            values.append(f'quant_compact_memory_bytes {float(stats["bytes"])}')
            if "disk_bytes" in stats:
                values.append(f'quant_workspace_total_bytes {int(stats["disk_bytes"])}')
            if "host_ram_used_ratio" in stats:
                values.append(f'quant_host_ram_used_ratio {float(stats["host_ram_used_ratio"])}')
            if "free_bytes" in stats:
                values.append(f'quant_workspace_free_bytes {int(stats["free_bytes"])}')
    return ("\n".join(values) + "\n").encode()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            body = collect()
        except Exception as exc:
            print(f"exporter_collect_failed error={type(exc).__name__}", file=sys.stderr, flush=True)
            self.send_error(503, "Serving unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9101), Handler).serve_forever()
