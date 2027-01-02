"""Local Read-Only MCP Server (JSON-RPC 2.0 over stdio) exposing QuantVision's 6 verified Serving tools.

Reuses web/backend/harness/tools.py and snapshot_reader.py directly with zero duplicated business logic.
Intended strictly for local AI clients (Antigravity, Claude Desktop, Cursor) — never deployed to AWS.

Usage:
    # Preview mode (Parquet fixture):
    python -m scripts.mcp_server --source preview --preview-dir .local/copilot-demo

    # Serving mode (local PostgreSQL via crypto_quant_reader env / .local/reader.env):
    python -m scripts.mcp_server --source serving
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import sys
from time import monotonic
from typing import Any, Callable, TextIO

from dashboard import data as dashboard_data
from web.backend.harness.contracts import ALLOWED_TOOLS, HARNESS_VERSION
from web.backend.harness.snapshot_reader import (
    HarnessSnapshot,
    ReleaseKeyedToolCache,
    build_snapshot_from_payload,
    read_serving_harness_snapshot,
)
from web.backend.harness.tools import TOOL_DECLARATIONS, execute_tool

MCP_PROTOCOL_VERSION = "2025-03-26"
SUPPORTED_PROTOCOL_VERSIONS = frozenset({"2025-03-26", "2024-11-05"})
SERVER_NAME = "quantvision-serving-mcp"
SERVER_VERSION = "0.3.2"
DEFAULT_CACHE_TTL_S = 60.0


def mcp_tool_definitions() -> list[dict[str, Any]]:
    """Convert QuantVision's 6 allowlisted tool declarations into standard MCP tool schemas."""
    return [
        {
            "name": decl["name"],
            "description": decl["description"],
            "inputSchema": decl["parameters"],
        }
        for decl in TOOL_DECLARATIONS
    ]


@dataclass
class _SnapshotState:
    expires: float = 0.0
    revision: Any = None
    snapshot: HarnessSnapshot | None = None


class QuantVisionMCPServer:
    """Stateless JSON-RPC 2.0 MCP handler over QuantVision's read-only Serving/Preview snapshot."""

    def __init__(
        self,
        snapshot_loader: Callable[[Any], tuple[Any, HarnessSnapshot | None]],
        *,
        cache_ttl_s: float = DEFAULT_CACHE_TTL_S,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._snapshot_loader = snapshot_loader
        self._cache_ttl_s = cache_ttl_s
        self._now_fn = now_fn or (lambda: datetime.now(UTC))
        self._snap_state = _SnapshotState()
        self._tool_cache = ReleaseKeyedToolCache(max_entries=128)

    def _get_snapshot(self) -> HarnessSnapshot:
        now_mono = monotonic()
        if self._snap_state.snapshot is not None and now_mono < self._snap_state.expires:
            return self._snap_state.snapshot
        rev, snap = self._snapshot_loader(self._snap_state.revision)
        if snap is None and self._snap_state.snapshot is not None and rev == self._snap_state.revision:
            self._snap_state.expires = now_mono + self._cache_ttl_s
            return self._snap_state.snapshot
        if snap is None:
            raise RuntimeError("Serving/Preview snapshot is unavailable.")
        self._snap_state = _SnapshotState(expires=now_mono + self._cache_ttl_s, revision=rev, snapshot=snap)
        return snap

    def handle_message(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 request/notification; return None for notifications."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return {
                "jsonrpc": "2.0",
                "id": msg.get("id") if isinstance(msg, dict) else None,
                "error": {"code": -32600, "message": "Invalid JSON-RPC 2.0 request."},
            }

        method = msg.get("method")
        msg_id = msg.get("id")
        is_notification = "id" not in msg

        if method == "notifications/initialized":
            return None

        if method == "initialize":
            params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
            requested = str(params.get("protocolVersion") or "")
            protocol = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else MCP_PROTOCOL_VERSION
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": protocol,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": SERVER_NAME,
                        "version": SERVER_VERSION,
                        "harnessVersion": HARNESS_VERSION,
                    },
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"tools": mcp_tool_definitions()},
            }

        if method == "tools/call":
            params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
            tool_name = str(params.get("name") or "")
            arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
            if tool_name not in ALLOWED_TOOLS:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {"code": -32602, "message": f"Unknown or unauthorized tool: {tool_name}"},
                }
            try:
                snap = self._get_snapshot()
                cacheable = tool_name != "get_data_quality"
                out = self._tool_cache.get(snap.revision_key, tool_name, arguments) if cacheable else None
                if out is None:
                    out = execute_tool(tool_name, arguments, snap, now_utc=self._now_fn())
                    if cacheable and out.status in ("ok", "partial"):
                        self._tool_cache.set(snap.revision_key, tool_name, arguments, out)
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "isError": True,
                        "content": [{"type": "text", "text": f"Tool execution error ({type(exc).__name__})."}],
                    },
                }

            payload = out.model_dump()
            payload["provenance"] = {
                "source": snap.source,
                "cutoffs": snap.cutoffs,
                "lineage": {
                    scope: {
                        "release_id": info.get("release_id") or info.get("slot"),
                        "publish_health": info.get("publish_health"),
                    }
                    for scope, info in snap.lineage.items()
                    if isinstance(info, dict)
                },
            }
            text_body = f"{out.summary_vi}\n\n{json.dumps(payload, ensure_ascii=False, default=str)}"
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "isError": out.status == "rejected",
                    "content": [{"type": "text", "text": text_body}],
                    "structuredContent": payload,
                },
            }

        if is_notification:
            return None
        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(self, stdin: TextIO = sys.stdin, stdout: TextIO = sys.stdout) -> int:
        """Serve newline-delimited JSON-RPC 2.0 MCP messages on stdio."""
        for raw_line in stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "Parse error: invalid JSON."},
                }
                stdout.write(json.dumps(err, ensure_ascii=False) + "\n")
                stdout.flush()
                continue

            resp = self.handle_message(parsed)
            if resp is not None:
                stdout.write(json.dumps(resp, ensure_ascii=False, default=str) + "\n")
                stdout.flush()
        return 0


def _make_preview_loader(preview_root: Path) -> Callable[[Any], tuple[Any, HarnessSnapshot | None]]:
    resolved_root = preview_root.resolve()

    def _load(previous_rev: Any) -> tuple[Any, HarnessSnapshot | None]:
        version = (resolved_root / "current").read_text(encoding="utf-8").strip()
        if not version or Path(version).name != version:
            raise ValueError("Invalid preview pointer.")
        folder = (resolved_root / version).resolve()
        if folder.parent != resolved_root:
            raise ValueError("Invalid preview pointer.")
        rev = ("preview", str(folder))
        if previous_rev == rev:
            return rev, None
        rows = dashboard_data.read_preview(folder)
        if not dashboard_data.validate(rows):
            raise ValueError("Invalid preview snapshot.")
        payload = {**rows, "preview": True, "release": rows["quality"][0]["last_day"]}
        return rev, build_snapshot_from_payload(payload, source="preview", revision=rev)

    return _load


def _make_serving_loader() -> Callable[[Any], tuple[Any, HarnessSnapshot | None]]:
    def _load(previous_rev: Any) -> tuple[Any, HarnessSnapshot | None]:
        from infra.runtime.db import connect

        with connect("reader") as db:
            return read_serving_harness_snapshot(db, previous_revision=previous_rev)

    return _load


def main(argv: list[str] | None = None) -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        choices=("serving", "preview"),
        default=os.getenv("DASHBOARD_SOURCE", "serving"),
        help="Read-only data source: 'serving' (PostgreSQL reader) or 'preview' (Parquet fixture).",
    )
    parser.add_argument(
        "--preview-dir",
        default=os.getenv("DASHBOARD_PREVIEW_DIR", ".local/dashboard-preview"),
        help="Preview root folder containing 'current' pointer (used when --source=preview).",
    )
    args = parser.parse_args(argv)

    loader = (
        _make_preview_loader(Path(args.preview_dir))
        if args.source == "preview"
        else _make_serving_loader()
    )
    server = QuantVisionMCPServer(loader)
    return server.serve_stdio()


if __name__ == "__main__":
    raise SystemExit(main())
