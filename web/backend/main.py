"""Serve the dashboard from a validated Serving snapshot or an explicit preview."""
import gzip
import hashlib
import logging
import os
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
from threading import Lock
from time import monotonic, perf_counter

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from dashboard import data

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "web/frontend/dist"
GZIP_LEVEL = 1
app = FastAPI(openapi_url=None)
_lock = Lock()
_metrics_lock = Lock()
_requests = {200: 0, 304: 0, 503: 0, 500: 0}
_buckets = dict.fromkeys((0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 30), 0)
_seconds = 0.0


@dataclass(frozen=True)
class Representation:
    body: bytes
    gzipped: bytes
    etag: str


@dataclass(frozen=True)
class Snapshot:
    folder: Path | None
    expires: float
    revision: tuple | None
    payload: dict
    views: dict[str, Representation] = field(default_factory=dict)


_cache: Snapshot | None = None


def _accepts_gzip(header: str) -> bool:
    for part in header.lower().split(","):
        encoding, *params = (piece.strip() for piece in part.split(";"))
        if encoding != "gzip":
            continue
        q = next((p.partition("=")[2] for p in params if p.partition("=")[0].strip() == "q"), "1")
        try:
            return 0 < float(q) <= 1
        except ValueError:
            return False
    return False


def _preview_folder():
    root = Path(os.getenv("DASHBOARD_PREVIEW_DIR", ROOT / ".local/dashboard-preview")).resolve()
    version = (root / "current").read_text(encoding="utf-8").strip()
    if not version or Path(version).name != version:
        raise ValueError("Invalid preview pointer")
    folder = (root / version).resolve()
    if folder.parent != root:
        raise ValueError("Invalid preview pointer")
    return folder


def _snapshot(folder) -> Snapshot:
    global _cache
    with _lock:
        current = _cache if _cache and _cache.folder == folder else None
        if current and monotonic() < current.expires:
            return current
        revision = None
        if folder is None:
            from infra.runtime.db import connect

            with connect("reader") as db:
                revision, rows = data.read_versioned_serving(db, current.revision if current else None)
            if current and revision and revision == current.revision and rows is None:
                _cache = replace(current, expires=monotonic() + 60)
                return _cache
        else:
            rows = data.read_preview(folder)
        if not data.validate(rows):
            raise ValueError("Empty dashboard")
        payload = {**rows, "preview": folder is not None, "release": rows["quality"][0]["last_day"]}
        _cache = Snapshot(folder, monotonic() + 60, revision, payload)
        return _cache


# Each page receives a complete, atomic projection of a single release.
_VIEWS = {"overview": (), "options": ("options",), "orderflow": ("flow",),
          "history": ("defi_history", "hourly_days")}


def _project(snapshot: Snapshot, view: str) -> Representation:
    with _lock:
        if view in snapshot.views:
            return snapshot.views[view]
        payload = snapshot.payload.copy()
        if view != "full":
            bars = payload["bars"]
            payload["price_start"] = min(row["day"] for row in bars)
            # 90 returns need 91 closes plus 29 preceding closes for SMA30.
            start = (date.fromisoformat(payload["release"]) - timedelta(days=119)).isoformat()
            payload["bars"] = [row for row in bars if row["day"] >= start]
            payload["market_hour"] = max((row["bar_ts"] for row in payload.get("flow", [])), default=None)
            for name in ("options", "flow", "defi_history", "hourly_days"):
                if name not in _VIEWS[view]:
                    payload.pop(name, None)
        body = JSONResponse(payload).body
        result = Representation(body, gzip.compress(body, compresslevel=GZIP_LEVEL),
                                f'W/"{hashlib.sha256(body).hexdigest()}"')
        snapshot.views[view] = result
        return result


@app.get("/api/health")
def health():
    """Fast liveness probe: stays lightweight for Caddy/Docker checks."""
    return {"status": "ok"}


@app.get("/api/ready")
def ready():
    """Readiness probe requiring DB connectivity, migrated schema, and active required releases (R25)."""
    source = os.getenv("DASHBOARD_SOURCE", "serving")
    if source == "preview":
        try:
            folder = _preview_folder()
            if not folder.is_dir() or not (folder / "screener.parquet").is_file():
                raise ValueError("Preview fixture incomplete")
            return {"status": "ready", "source": "preview"}
        except Exception as exc:
            logging.getLogger(__name__).warning("Readiness preview check failed (%s)", type(exc).__name__)
            return JSONResponse({"status": "not_ready", "source": "preview"}, status_code=503)
    if source != "serving":
        return JSONResponse({"status": "not_ready", "source": source}, status_code=503)
    try:
        from infra.runtime.db import connect

        required_scopes = {"hourly", "daily"}
        with connect("reader") as db:
            db.execute("SET statement_timeout = '2s'")
            ping = db.execute("SELECT 1").fetchone()
            if not ping or ping[0] != 1:
                raise RuntimeError("DB ping failed")
            has_releases = bool(
                db.execute("SELECT to_regclass('serving.serving_releases') IS NOT NULL").fetchone()[0]
            )
            if not has_releases:
                return JSONResponse(
                    {"status": "not_ready", "source": "serving", "reason": "serving_schema_missing"},
                    status_code=503,
                )
            active_scopes = sorted(
                row[0]
                for row in db.execute(
                    "SELECT scope FROM serving.serving_releases "
                    "WHERE is_current AND status = 'PUBLISHED' ORDER BY scope"
                ).fetchall()
            )
        if not required_scopes.issubset(active_scopes):
            return JSONResponse(
                {
                    "status": "not_ready",
                    "source": "serving",
                    "reason": "missing_required_releases",
                    "active_scopes": active_scopes,
                },
                status_code=503,
            )
        return {"status": "ready", "source": "serving", "active_scopes": active_scopes}
    except Exception as exc:
        logging.getLogger(__name__).warning("Readiness DB check failed (%s)", type(exc).__name__)
        return JSONResponse({"status": "not_ready", "source": "serving"}, status_code=503)


@app.get("/metrics", include_in_schema=False)
def metrics():
    with _metrics_lock:
        count = sum(_requests.values())
        lines = ["# TYPE quant_dashboard_requests_total counter"]
        lines.extend(f'quant_dashboard_requests_total{{status="{code}"}} {n}' for code, n in _requests.items())
        lines.append("# TYPE quant_dashboard_seconds histogram")
        lines.extend(f'quant_dashboard_seconds_bucket{{le="{limit}"}} {n}' for limit, n in _buckets.items())
        lines.extend((f'quant_dashboard_seconds_bucket{{le="+Inf"}} {count}',
                      f"quant_dashboard_seconds_sum {_seconds}", f"quant_dashboard_seconds_count {count}"))
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


@app.get("/api/dashboard")
def dashboard(request: Request):
    global _seconds
    start = perf_counter()
    code = 500
    try:
        response = _dashboard_response(request)
        code = response.status_code
        return response
    except HTTPException as exc:
        code = exc.status_code
        raise
    finally:
        elapsed = perf_counter() - start
        with _metrics_lock:
            _requests[code if code in _requests else 500] += 1
            _seconds += elapsed
            for limit in _buckets:
                if elapsed <= limit:
                    _buckets[limit] += 1


def _dashboard_response(request: Request):
    source = os.getenv("DASHBOARD_SOURCE", "serving")
    if source not in ("serving", "preview"):
        raise HTTPException(503, "Cấu hình nguồn dữ liệu không hợp lệ.")
    view = request.query_params.get("view", "full")
    if view != "full" and view not in _VIEWS:
        raise HTTPException(400, "Unknown dashboard view")
    try:
        snapshot = _snapshot(_preview_folder() if source == "preview" else None)
        snapshot = _project(snapshot, view)
    except Exception as exc:
        logging.getLogger(__name__).warning("Dashboard read failed (%s)", type(exc).__name__)
        name = "bản xem thử" if source == "preview" else "Serving"
        raise HTTPException(503, f"Chưa đọc được dữ liệu hợp lệ từ {name}.") from None
    headers = {"Cache-Control": "no-store", "Vary": "Accept-Encoding", "ETag": snapshot.etag}
    tags = {tag.strip().removeprefix("W/") for tag in request.headers.get("if-none-match", "").split(",")}
    if "*" in tags or snapshot.etag.removeprefix("W/") in tags:
        return Response(status_code=304, headers=headers)
    if _accepts_gzip(request.headers.get("accept-encoding", "")):
        return Response(
            snapshot.gzipped,
            media_type="application/json",
            headers={**headers, "Content-Encoding": "gzip"},
        )
    return Response(snapshot.body, media_type="application/json", headers=headers)


if DIST.is_dir():
    # The API negotiates its cached representations itself, including gzip;q=0.
    app.mount("/", GZipMiddleware(StaticFiles(directory=DIST, html=True), compresslevel=GZIP_LEVEL))
