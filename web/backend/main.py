"""Serve the dashboard from a validated Serving snapshot or an explicit preview."""
import logging
import os
from pathlib import Path
from threading import Lock
from time import monotonic

from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from dashboard import data

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "web/frontend/dist"
app = FastAPI(openapi_url=None)
app.add_middleware(GZipMiddleware, compresslevel=3)
_lock = Lock()
_cache: tuple[Path | None, float, bytes] | None = None


def _preview_folder():
    root = Path(os.getenv("DASHBOARD_PREVIEW_DIR", ROOT / ".local/dashboard-preview")).resolve()
    version = (root / "current").read_text(encoding="utf-8").strip()
    if not version or Path(version).name != version:
        raise ValueError("Invalid preview pointer")
    folder = (root / version).resolve()
    if folder.parent != root:
        raise ValueError("Invalid preview pointer")
    return folder


def _snapshot(folder):
    global _cache
    with _lock:
        if _cache and _cache[0] == folder and monotonic() < _cache[1]:
            return _cache[2]
        if folder is None:
            from infra.runtime.db import connect

            with connect("reader") as db:
                rows = data.read_serving(db)
        else:
            rows = data.read_preview(folder)
        if not data.validate(rows):
            raise ValueError("Empty dashboard")
        body = JSONResponse({
            **rows, "preview": folder is not None, "release": rows["quality"][0]["last_day"],
        }).body
        _cache = (folder, monotonic() + 60, body)
        return body


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/dashboard")
def dashboard():
    source = os.getenv("DASHBOARD_SOURCE", "serving")
    if source not in ("serving", "preview"):
        raise HTTPException(503, "Cấu hình nguồn dữ liệu không hợp lệ.")
    try:
        body = _snapshot(_preview_folder() if source == "preview" else None)
    except Exception as exc:
        logging.getLogger(__name__).warning("Dashboard read failed (%s)", type(exc).__name__)
        name = "bản xem thử" if source == "preview" else "Serving"
        raise HTTPException(503, f"Chưa đọc được dữ liệu hợp lệ từ {name}.") from None
    return Response(body, media_type="application/json", headers={"Cache-Control": "no-store"})


if DIST.is_dir():
    app.mount("/", StaticFiles(directory=DIST, html=True))
