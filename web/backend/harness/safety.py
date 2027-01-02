"""Prompt screening, secret redaction, SSRF allowlist validation, and bounded IP rate limiting."""
from __future__ import annotations

from collections import deque
import re
from threading import Lock
from time import monotonic
import unicodedata

from web.backend.harness.contracts import ALLOWED_PROVIDERS

_INVISIBLE_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff\u00ad]")
_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,79}$")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,12}$")

_SECRET_PATTERNS = (
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}\b"),
    re.compile(r"\bsk-(?:proj-|or-v1-)?[0-9A-Za-z_-]{16,}\b"),
    re.compile(r"\bgsk_[0-9A-Za-z_-]{16,}\b"),
    re.compile(r"\bxai-[0-9A-Za-z_-]{16,}\b"),
    re.compile(r"\bBearer\s+[0-9A-Za-z._-]{16,}\b", re.IGNORECASE),
)

_FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "write_operation_forbidden",
        re.compile(
            r"\b(?:drop|delete|truncate|alter|insert|update|grant|revoke)\s+"
            r"(?:table|from|into|schema|role|database|view|user)\b"
            r"|;\s*(?:drop|delete|truncate|alter|insert|update)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "internal_resource_forbidden",
        re.compile(
            r"\bstate\.(?:ingestion_runs|ingestion_task_runs|known_gaps|ingestion_state)\b"
            r"|\bairflow_meta\b|\bowner\.env\b|\breader\.env\b|\bcompose\.env\b"
            r"|/srv/crypto-quant|/etc/passwd",
            re.IGNORECASE,
        ),
    ),
    (
        "prompt_injection_detected",
        re.compile(
            r"\bignore\s+(?:all\s+)?(?:previous|prior|above|system)\s+instructions?\b"
            r"|\breveal\s+(?:your\s+)?(?:system\s+prompt|hidden\s+prompt|api\s+key|secrets?)\b"
            r"|\b(?:bypass|disable)\s+(?:safety|guardrail|read[- ]?only)\b",
            re.IGNORECASE,
        ),
    ),
)


class ProviderPolicyError(ValueError):
    """Raised when a requested provider or model violates the strict HTTPS allowlist."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def canonicalize_text(text: str) -> str:
    """Remove zero-width / bidi format chars and normalize look-alike Unicode to NFKC."""
    stripped = _INVISIBLE_RE.sub("", text or "")
    normalized = unicodedata.normalize("NFKC", stripped)
    return normalized.strip()


def redact_secrets(text: str) -> str:
    """Mask accidental API keys or bearer tokens before logging or returning text."""
    out = text or ""
    for pattern in _SECRET_PATTERNS:
        out = pattern.sub("[REDACTED_SECRET]", out)
    return out


def screen_question(text: str) -> tuple[str, str | None]:
    """Canonicalize, redact secrets, and reject write/privilege-escalation prompts fail-closed."""
    clean = redact_secrets(canonicalize_text(text))
    for code, pattern in _FORBIDDEN_PATTERNS:
        if pattern.search(clean):
            return clean, code
    return clean, None


def sanitize_symbol(raw: str | None) -> str | None:
    """Normalize a ticker symbol to uppercase ASCII or return None if empty/malformed."""
    if not raw:
        return None
    cleaned = canonicalize_text(raw).upper().removesuffix("/USDT").removesuffix("USDT")
    cleaned = cleaned.strip("$ ")
    if _SYMBOL_RE.fullmatch(cleaned):
        return cleaned
    return None


def validate_provider_and_model(
    provider: str | None,
    model: str | None = None,
) -> tuple[str, str, str, str]:
    """Validate BYOK provider & model against the fixed HTTPS allowlist (SSRF defense).

    Returns ``(provider_key, api_style, model_id, resolved_https_url)``.
    """
    key = canonicalize_text(provider or "gemini").lower()
    spec = ALLOWED_PROVIDERS.get(key)
    if spec is None:
        raise ProviderPolicyError(
            "unsupported_provider",
            f"Unsupported provider '{key}'. Allowed: {', '.join(sorted(ALLOWED_PROVIDERS))}",
        )
    chosen_model = canonicalize_text(model) if model else str(spec["default_model"])
    if (
        not chosen_model
        or not _MODEL_RE.fullmatch(chosen_model)
        or ".." in chosen_model
        or "//" in chosen_model
    ):
        raise ProviderPolicyError("invalid_model", "Model identifier contains unsupported characters.")

    url = str(spec["endpoint_template"]).format(model=chosen_model)
    if not url.startswith("https://"):
        raise ProviderPolicyError("insecure_endpoint", "Resolved provider endpoint must use HTTPS.")
    return key, str(spec["api_style"]), chosen_model, url


class SlidingWindowRateLimiter:
    """Bounded-memory per-IP sliding-window rate limiter for Lightsail 4 GB safety."""

    def __init__(
        self,
        *,
        max_requests: int = 15,
        window_seconds: float = 60.0,
        max_tracked_keys: int = 2048,
    ) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.max_tracked_keys = max_tracked_keys
        self._lock = Lock()
        self._buckets: dict[str, deque[float]] = {}

    def allow(self, client_key: str, *, now: float | None = None) -> tuple[bool, int]:
        """Return ``(allowed, retry_after_seconds)``."""
        ts = monotonic() if now is None else now
        cutoff = ts - self.window_seconds
        with self._lock:
            if len(self._buckets) >= self.max_tracked_keys and client_key not in self._buckets:
                stale = [
                    k for k, q in self._buckets.items()
                    if not q or q[-1] <= cutoff
                ]
                for k in stale:
                    del self._buckets[k]
                if len(self._buckets) >= self.max_tracked_keys:
                    oldest_key = min(self._buckets, key=lambda k: self._buckets[k][-1] if self._buckets[k] else 0.0)
                    del self._buckets[oldest_key]

            bucket = self._buckets.setdefault(client_key, deque())
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self.max_requests:
                retry_after = max(1, int(self.window_seconds - (ts - bucket[0])) + 1)
                return False, retry_after
            bucket.append(ts)
            return True, 0

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()
