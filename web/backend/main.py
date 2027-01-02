"""Serve the dashboard from a validated Serving snapshot or an explicit preview."""
import gzip
import hashlib
import ipaddress
import json
import logging
import os
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
from threading import BoundedSemaphore, Lock
from time import monotonic, perf_counter

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from dashboard import data
from web.backend.harness import (
    ALLOWED_PROVIDERS,
    HARNESS_VERSION,
    PRESETS,
    PROMPT_REVISION,
    TOOL_DECLARATIONS,
    CopilotRequest,
    HarnessSnapshot,
    InFlightDeduplicator,
    QuantCopilotEngine,
    SlidingWindowRateLimiter,
    build_snapshot_from_payload,
    list_provider_models,
    ping_provider_key,
    read_serving_harness_snapshot,
)

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "web/frontend/dist"
GZIP_LEVEL = 1
app = FastAPI(openapi_url=None)
_lock = Lock()
_harness_lock = Lock()
_metrics_lock = Lock()
_requests = {200: 0, 304: 0, 503: 0, 500: 0}
_buckets = dict.fromkeys((0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15, 30), 0)
_seconds = 0.0
_copilot_requests: dict[tuple[str, int], int] = {}
_copilot_tool_calls: dict[tuple[str, str], int] = {}
_copilot_engine = QuantCopilotEngine()
_copilot_limiter = SlidingWindowRateLimiter(
    max_requests=max(1, min(120, int(os.getenv("QUANT_COPILOT_RATE_LIMIT", "24")))),
    window_seconds=60.0,
)
_copilot_inflight = InFlightDeduplicator(ttl_seconds=30.0)
_copilot_semaphore = BoundedSemaphore(
    max(2, min(64, int(os.getenv("QUANT_COPILOT_MAX_CONCURRENT", "12"))))
)


@dataclass(frozen=True)
class _HarnessCacheEntry:
    folder: Path | None
    expires: float
    revision: object
    snapshot: HarnessSnapshot


_harness_cache: _HarnessCacheEntry | None = None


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
        lines.append("# TYPE quant_copilot_requests_total counter")
        for (mode, code), n in sorted(_copilot_requests.items()):
            lines.append(f'quant_copilot_requests_total{{mode="{mode}",status="{code}"}} {n}')
        lines.append("# TYPE quant_copilot_tool_calls_total counter")
        for (tool, status), n in sorted(_copilot_tool_calls.items()):
            lines.append(f'quant_copilot_tool_calls_total{{tool="{tool}",status="{status}"}} {n}')
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


def _copilot_enabled() -> bool:
    return os.getenv("QUANT_COPILOT_ENABLED", "1").strip().lower() not in ("0", "false", "off", "no")


_TRUSTED_PROXY_NETS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
)


def _is_trusted_proxy(host: str) -> bool:
    if host in ("localhost", "testclient"):
        return True
    try:
        addr = ipaddress.ip_address(host)
        return any(addr in net for net in _TRUSTED_PROXY_NETS)
    except ValueError:
        return False


def _client_key(request: Request) -> str:
    peer = request.client.host if request.client else "unknown"
    if _is_trusted_proxy(peer):
        # Trust only the rightmost hop appended by our reverse proxy (Caddy), preventing XFF spoofing.
        xff_parts = [p.strip() for p in request.headers.get("x-forwarded-for", "").split(",") if p.strip()]
        if xff_parts:
            return xff_parts[-1][:64]
        real_ip = request.headers.get("x-real-ip", "").strip()
        if real_ip:
            return real_ip[:64]
    return peer[:64]


def _slot_key(request: Request, provider: str | None, model: str | None) -> str:
    explicit = (request.headers.get("x-copilot-slot") or "").strip()[:48]
    if explicit:
        return f"{explicit}:{provider or 'det'}:{model or ''}"
    if provider:
        return f"{provider}:{model or ''}"
    return ""


def _resolve_byok_credentials(request: Request) -> tuple[str | None, str | None, str | None]:
    """Read optional BYOK headers (never stored/logged) or local dev env key when unset."""
    header_key = (request.headers.get("x-llm-api-key") or "").strip()
    header_provider = (request.headers.get("x-llm-provider") or "").strip() or None
    header_model = (request.headers.get("x-llm-model") or "").strip() or None
    if header_key:
        return header_key, header_provider or "gemini", header_model
    env_key = (os.getenv("QUANT_COPILOT_API_KEY") or "").strip()
    if env_key:
        return (
            env_key,
            header_provider or os.getenv("QUANT_COPILOT_PROVIDER", "gemini"),
            header_model or (os.getenv("QUANT_COPILOT_MODEL") or None),
        )
    return None, None, None


def _harness_snapshot() -> HarnessSnapshot:
    global _harness_cache
    source = os.getenv("DASHBOARD_SOURCE", "serving")
    if source not in ("serving", "preview"):
        raise HTTPException(503, "Cấu hình nguồn dữ liệu không hợp lệ.")
    folder = _preview_folder() if source == "preview" else None
    with _harness_lock:
        current = _harness_cache if _harness_cache and _harness_cache.folder == folder else None
        if current and monotonic() < current.expires:
            return current.snapshot
        if folder is None:
            from infra.runtime.db import connect

            with connect("reader") as db:
                revision, snap = read_serving_harness_snapshot(db, current.revision if current else None)
            if current and revision is not None and revision == current.revision and snap is None:
                _harness_cache = replace(current, expires=monotonic() + 60)
                return _harness_cache.snapshot
            if snap is None or not data.validate(snap.payload):
                raise ValueError("Empty Serving snapshot")
            _harness_cache = _HarnessCacheEntry(None, monotonic() + 60, revision, snap)
            return snap
        base = _snapshot(folder)
        snap = build_snapshot_from_payload(base.payload, source="preview", revision=base.revision)
        _harness_cache = _HarnessCacheEntry(folder, monotonic() + 60, base.revision, snap)
        return snap


def _record_copilot_metrics(mode: str, status_code: int, tool_calls: list[dict] | None = None) -> None:
    safe_mode = mode if mode in ("deterministic", "llm_grounded", "fallback_deterministic", "rejected", "error") else "error"
    with _metrics_lock:
        _copilot_requests[(safe_mode, status_code)] = _copilot_requests.get((safe_mode, status_code), 0) + 1
        for tc in tool_calls or ():
            t_name = str(tc.get("tool_name", "unknown"))
            t_status = str(tc.get("status", "unknown"))
            if t_name in {t["name"] for t in TOOL_DECLARATIONS} and t_status in ("ok", "partial", "rejected", "unavailable"):
                _copilot_tool_calls[(t_name, t_status)] = _copilot_tool_calls.get((t_name, t_status), 0) + 1


@app.get("/api/copilot/meta")
def copilot_meta():
    """Return read-only Copilot capabilities, allowlisted BYOK providers, and presets (no secrets)."""
    return JSONResponse(
        {
            "enabled": _copilot_enabled(),
            "harness_version": HARNESS_VERSION,
            "prompt_revision": PROMPT_REVISION,
            "ml_tool_enabled": False,
            "server_key_configured": bool((os.getenv("QUANT_COPILOT_API_KEY") or "").strip()),
            "providers": [
                {
                    "id": pid,
                    "label": spec["label"],
                    "default_model": spec["default_model"],
                    "models": list(spec["models"]),
                }
                for pid, spec in ALLOWED_PROVIDERS.items()
            ],
            "presets": PRESETS,
            "tools": [{"name": t["name"], "description": t["description"]} for t in TOOL_DECLARATIONS],
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/copilot/test-key")
def copilot_test_key(request: Request):
    """Run a minimal read-only connectivity check for a BYOK API key (zero storage, zero key echo)."""
    if not _copilot_enabled():
        _record_copilot_metrics("error", 503)
        raise HTTPException(503, "QuantVision Copilot đang tắt theo cấu hình vận hành.")
    allowed, retry_after = _copilot_limiter.allow(_client_key(request))
    if not allowed:
        _record_copilot_metrics("rejected", 429)
        return JSONResponse(
            {"detail": "Vượt giới hạn tốc độ kiểm tra kết nối. Vui lòng thử lại sau."},
            status_code=429,
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )
    api_key, provider, model = _resolve_byok_credentials(request)
    if not api_key:
        return JSONResponse(
            {"ok": False, "code": "missing_api_key", "message": "Chưa cung cấp API key để kiểm tra."},
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )
    if not _copilot_semaphore.acquire(blocking=False):
        _record_copilot_metrics("rejected", 503)
        return JSONResponse(
            {"ok": False, "code": "server_busy", "message": "Copilot đang có nhiều yêu cầu đồng thời, thử lại sau vài giây."},
            status_code=503,
            headers={"Retry-After": "3", "Cache-Control": "no-store"},
        )
    try:
        result = ping_provider_key(
            provider=provider or "gemini",
            model=model,
            api_key=api_key,
            transport=_copilot_engine.transport,
        )
    finally:
        _copilot_semaphore.release()
    code = 200 if result.get("ok") else (400 if result.get("code") in ("unsupported_provider", "invalid_model") else 502)
    return JSONResponse(result, status_code=code, headers={"Cache-Control": "no-store"})


@app.post("/api/copilot/models")
def copilot_list_models(request: Request):
    """Fetch live chat-capable models enabled on a user's BYOK key (SSRF-allowlisted, zero storage)."""
    if not _copilot_enabled():
        _record_copilot_metrics("error", 503)
        raise HTTPException(503, "QuantVision Copilot đang tắt theo cấu hình vận hành.")
    allowed, retry_after = _copilot_limiter.allow(_client_key(request))
    if not allowed:
        _record_copilot_metrics("rejected", 429)
        return JSONResponse(
            {"detail": "Vượt giới hạn tốc độ tải danh sách model. Vui lòng thử lại sau."},
            status_code=429,
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )
    api_key, provider, _ = _resolve_byok_credentials(request)
    if not api_key:
        return JSONResponse(
            {"ok": False, "code": "missing_api_key", "message": "Cần dán API key để tải danh sách model từ nhà cung cấp.", "models": []},
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )
    if not _copilot_semaphore.acquire(blocking=False):
        _record_copilot_metrics("rejected", 503)
        return JSONResponse(
            {"ok": False, "code": "server_busy", "message": "Copilot đang bận, thử lại sau vài giây.", "models": []},
            status_code=503,
            headers={"Retry-After": "3", "Cache-Control": "no-store"},
        )
    try:
        result = list_provider_models(provider=provider or "gemini", api_key=api_key)
    finally:
        _copilot_semaphore.release()
    code = 200 if result.get("ok") else (400 if result.get("code") in ("unsupported_provider", "invalid_model") else 502)
    return JSONResponse(result, status_code=code, headers={"Cache-Control": "no-store"})


@app.post("/api/copilot/ask")
def copilot_ask(payload: CopilotRequest, request: Request):
    """Execute one grounded read-only Copilot turn (No-Key deterministic or BYOK LLM)."""
    if not _copilot_enabled():
        _record_copilot_metrics("error", 503)
        raise HTTPException(503, "QuantVision Copilot đang tắt theo cấu hình vận hành.")
    client_id = _client_key(request)
    allowed, retry_after = _copilot_limiter.allow(client_id)
    if not allowed:
        _record_copilot_metrics("rejected", 429)
        return JSONResponse(
            {"detail": "Vượt giới hạn tốc độ truy vấn Copilot. Vui lòng thử lại sau."},
            status_code=429,
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )
    api_key, provider, model = _resolve_byok_credentials(request)
    fp = _copilot_inflight.fingerprint(
        client_id, payload.question, payload.preset_id, payload.symbol, slot=_slot_key(request, provider, model)
    )
    if not _copilot_inflight.acquire(fp):
        _record_copilot_metrics("rejected", 409)
        return JSONResponse(
            {"detail": "Câu hỏi này đang được xử lý, vui lòng chờ kết quả."},
            status_code=409,
            headers={"Cache-Control": "no-store"},
        )
    if not _copilot_semaphore.acquire(blocking=False):
        _copilot_inflight.release(fp)
        _record_copilot_metrics("rejected", 503)
        return JSONResponse(
            {"detail": "Copilot đang có nhiều yêu cầu đồng thời, vui lòng thử lại sau vài giây."},
            status_code=503,
            headers={"Retry-After": "3", "Cache-Control": "no-store"},
        )
    try:
        try:
            snap = _harness_snapshot()
        except HTTPException:
            _record_copilot_metrics("error", 503)
            raise
        except Exception as exc:
            logging.getLogger(__name__).warning("Copilot snapshot load failed (%s)", type(exc).__name__)
            _record_copilot_metrics("error", 503)
            raise HTTPException(503, "Chưa đọc được dữ liệu hợp lệ cho Copilot.") from None

        response = _copilot_engine.ask(payload, snap, api_key=api_key, provider=provider, model=model)
        code = 200 if response.mode != "rejected" else 400
        _record_copilot_metrics(response.mode, code, [tc.model_dump() for tc in response.tool_calls])
        return JSONResponse(response.model_dump(), status_code=code, headers={"Cache-Control": "no-store"})
    finally:
        _copilot_semaphore.release()
        _copilot_inflight.release(fp)


@app.post("/api/copilot/stream")
def copilot_stream(payload: CopilotRequest, request: Request):
    """Stream Copilot execution steps (routing -> tools -> synthesis -> result) via SSE."""
    if not _copilot_enabled():
        _record_copilot_metrics("error", 503)
        raise HTTPException(503, "QuantVision Copilot đang tắt theo cấu hình vận hành.")
    client_id = _client_key(request)
    allowed, retry_after = _copilot_limiter.allow(client_id)
    if not allowed:
        _record_copilot_metrics("rejected", 429)
        return JSONResponse(
            {"detail": "Vượt giới hạn tốc độ truy vấn Copilot. Vui lòng thử lại sau."},
            status_code=429,
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )
    api_key, provider, model = _resolve_byok_credentials(request)
    fp = _copilot_inflight.fingerprint(
        client_id, payload.question, payload.preset_id, payload.symbol, slot=_slot_key(request, provider, model)
    )
    if not _copilot_inflight.acquire(fp):
        _record_copilot_metrics("rejected", 409)
        return JSONResponse(
            {"detail": "Câu hỏi này đang được xử lý, vui lòng chờ kết quả."},
            status_code=409,
            headers={"Cache-Control": "no-store"},
        )
    if not _copilot_semaphore.acquire(blocking=False):
        _copilot_inflight.release(fp)
        _record_copilot_metrics("rejected", 503)
        return JSONResponse(
            {"detail": "Copilot đang có nhiều yêu cầu đồng thời, vui lòng thử lại sau vài giây."},
            status_code=503,
            headers={"Retry-After": "3", "Cache-Control": "no-store"},
        )
    try:
        snap = _harness_snapshot()
    except HTTPException:
        _copilot_semaphore.release()
        _copilot_inflight.release(fp)
        _record_copilot_metrics("error", 503)
        raise
    except Exception as exc:
        _copilot_semaphore.release()
        _copilot_inflight.release(fp)
        logging.getLogger(__name__).warning("Copilot stream snapshot load failed (%s)", type(exc).__name__)
        _record_copilot_metrics("error", 503)
        raise HTTPException(503, "Chưa đọc được dữ liệu hợp lệ cho Copilot.") from None

    def event_generator():
        final_mode = "error"
        final_tools: list[dict] = []
        try:
            for evt in _copilot_engine.stream_events(
                payload, snap, api_key=api_key, provider=provider, model=model
            ):
                if evt.get("type") == "result":
                    data_obj = evt.get("data") or {}
                    final_mode = str(data_obj.get("mode", "error"))
                    final_tools = list(data_obj.get("tool_calls") or [])
                yield f"data: {json.dumps(evt, ensure_ascii=False)}\n\n"
            yield f"data: {json.dumps({'type': 'done'})}\n\n"
        except Exception as exc:
            logging.getLogger(__name__).warning("Copilot stream error (%s)", type(exc).__name__)
            yield f"data: {json.dumps({'type': 'error', 'content': 'Copilot stream failed.'})}\n\n"
        finally:
            _copilot_semaphore.release()
            _copilot_inflight.release(fp)
            _record_copilot_metrics(final_mode, 200 if final_mode != "rejected" else 400, final_tools)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )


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
