"""Structured events deliberately exclude connection strings and HTTP bodies."""
import json
from datetime import UTC, datetime


def log_event(event, **fields):
    allowed = {"run_id", "symbol", "dataset", "status", "rows", "duration_ms"}
    print(json.dumps({"ts": datetime.now(UTC).isoformat(), "event": event,
                      **{k: v for k, v in fields.items() if k in allowed}}, default=str), flush=True)
