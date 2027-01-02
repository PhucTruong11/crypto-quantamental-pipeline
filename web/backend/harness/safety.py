"""Prompt screening, secret redaction, SSRF allowlist validation, and bounded IP rate limiting."""
from __future__ import annotations

from collections import deque
import hashlib
import re
from threading import Lock
from time import monotonic
import unicodedata

from web.backend.harness.contracts import ALLOWED_PROVIDERS

_INVISIBLE_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff\u00ad]")
_MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,79}$")
_SYMBOL_RE = re.compile(r"^[A-Z0-9]{2,12}$")
_NUMERIC_CLAIM_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?:\$)?"
    r"(-?\d{1,3}(?:\.\d{3})+(?:,\d+)?|-?\d{1,3}(?:[ ,]\d{3})+(?:[.,]\d+)?|-?\d+(?:[.,]\d+)?)"
    r"\s*(%|k|K|M|B|m|triệu|tr|tỷ|nghìn)?(?![A-Za-z0-9_])"
)
_DATE_OR_TIME_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?\b"
    r"|\b\d{1,2}/\d{1,2}(?:/\d{2,4})?\b"
    r"|\bngày\s+\d{1,2}(?:\s+tháng\s+\d{1,2}(?:\s+năm\s+\d{4})?)?\b"
    r"|\b\d{1,2}\s+tháng\s+\d{1,2}(?:\s+năm\s+\d{4})?\b"
    r"|\btháng\s+\d{1,2}(?:\s*/\s*\d{4}|\s+năm\s+\d{4})?\b"
    r"|\b(?:c?var|es|expected\s+shortfall)\s*(?:95|99)\s*%"
    r"|\b\d{2}:\d{2}\b",
    re.IGNORECASE,
)
_BENIGN_CONSTANTS = frozenset({
    0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 12.0, 15.0, 20.0, 24.0, 30.0, 50.0, 54.0, 90.0, 100.0, 168.0,
})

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


class InFlightDeduplicator:
    """Reject identical concurrent in-flight requests per client (prevents double-click quota burn)."""

    def __init__(self, *, ttl_seconds: float = 30.0, max_entries: int = 512) -> None:
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self._lock = Lock()
        self._active: dict[str, float] = {}

    @staticmethod
    def fingerprint(
        client_key: str,
        question: str,
        preset_id: str | None,
        symbol: str | None,
        slot: str = "",
    ) -> str:
        base = f"{client_key}\0{canonicalize_text(question).lower()}\0{preset_id or ''}\0{(symbol or '').upper()}"
        raw = f"{base}\0{slot}" if slot else base
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]

    def acquire(self, key: str, *, now: float | None = None) -> bool:
        ts = monotonic() if now is None else now
        cutoff = ts - self.ttl_seconds
        with self._lock:
            stale = [k for k, started in self._active.items() if started <= cutoff]
            for k in stale:
                del self._active[k]
            if key in self._active:
                return False
            if len(self._active) >= self.max_entries:
                oldest = min(self._active, key=lambda k: self._active[k])
                del self._active[oldest]
            self._active[key] = ts
            return True

    def release(self, key: str) -> None:
        with self._lock:
            self._active.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._active.clear()


def _collect_evidence_numbers(obj: object, out: list[float]) -> None:
    if isinstance(obj, bool) or obj is None:
        return
    if isinstance(obj, (int, float)):
        val = float(obj)
        if val == val and abs(val) < 1e18:  # finite guard
            out.append(val)
            out.append(abs(val))
    elif isinstance(obj, dict):
        for v in obj.values():
            _collect_evidence_numbers(v, out)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            _collect_evidence_numbers(item, out)


def _parse_localized_candidates(raw_num: str) -> list[float]:
    cleaned = raw_num.replace(" ", "").strip()
    if not cleaned:
        return []
    out: list[float] = []
    if "," in cleaned and "." in cleaned:
        if cleaned.rfind(",") > cleaned.rfind("."):
            norm = cleaned.replace(".", "").replace(",", ".")
        else:
            norm = cleaned.replace(",", "")
        try:
            out.append(float(norm))
        except ValueError:
            pass
        return out
    if "," in cleaned:
        parts = cleaned.split(",")
        norm = cleaned.replace(",", ".") if (len(parts) == 2 and len(parts[1]) != 3) else cleaned.replace(",", "")
        try:
            out.append(float(norm))
        except ValueError:
            pass
        return out
    if "." in cleaned:
        parts = cleaned.split(".")
        if len(parts) > 2 and all(len(p) == 3 for p in parts[1:]):
            # Unambiguous multi-group Vietnamese dot-thousands (e.g. 1.600.000, 15.600.000).
            try:
                out.append(float(cleaned.replace(".", "")))
            except ValueError:
                pass
            return out
        try:
            out.append(float(cleaned))
        except ValueError:
            pass
        if len(parts) == 2 and len(parts[1]) == 3 and parts[0].lstrip("-").isdigit():
            # Ambiguous single-dot 3-digit group: could be English decimal (0.504) or VN thousands (3.200 / 118.463).
            try:
                out.append(float(cleaned.replace(".", "")))
            except ValueError:
                pass
        return out
    try:
        out.append(float(cleaned))
    except ValueError:
        pass
    return out


def verify_numeric_grounding(answer: str, evidence_objects: list[dict]) -> list[str]:
    """Check whether substantive numbers in LLM prose appear in verified TOOL_EVIDENCE.

    Supports English (1,200.5 / $1.2B) and Vietnamese (1.600.000 / 3.200 / 1 200,5 / 1,2 tỷ / 4 triệu) formats,
    while ignoring timeframe shorthand like 5m (5 minutes) and natural Vietnamese dates (ngày 29 tháng 12).
    Returns a deduplicated list of suspicious raw numeric tokens not matched in evidence.
    """
    evidence_nums: list[float] = []
    _collect_evidence_numbers(evidence_objects, evidence_nums)
    if not evidence_nums:
        return []

    normalized = (answer or "").replace("\u00a0", " ").replace("\u202f", " ").replace("\u2009", " ")
    scrubbed = _DATE_OR_TIME_RE.sub(" ", normalized)
    suspicious: list[str] = []
    for match in _NUMERIC_CLAIM_RE.finditer(scrubbed):
        raw_num = match.group(1)
        raw_suffix_exact = match.group(2) or ""
        raw_suffix = raw_suffix_exact.lower()
        token = match.group(0).strip()
        base_vals = _parse_localized_candidates(raw_num)
        if not base_vals:
            continue

        # Lowercase 'm' after a small integer (e.g. '5m', '12 m', '15m') denotes minutes/timeframes, not millions.
        if raw_suffix_exact == "m":
            if any(abs(v) in _BENIGN_CONSTANTS for v in base_vals):
                continue
            raw_suffix = ""
            raw_suffix_exact = ""

        if not raw_suffix and any(abs(v) in _BENIGN_CONSTANTS for v in base_vals):
            continue
        if not raw_suffix and any(2020 <= v <= 2035 and v.is_integer() for v in base_vals):
            continue

        candidates: list[float] = []
        for num in base_vals:
            candidates.append(num)
            if raw_suffix == "%":
                candidates.append(num / 100.0)
            elif raw_suffix in ("k", "nghìn"):
                candidates.append(num * 1e3)
            elif raw_suffix_exact == "M" or raw_suffix in ("triệu", "tr"):
                candidates.append(num * 1e6)
            elif raw_suffix_exact == "B" or raw_suffix == "tỷ":
                candidates.append(num * 1e9)
            elif not raw_suffix and 0.0 < abs(num) <= 100.0:
                candidates.append(num / 100.0)

        matched = False
        for cand in candidates:
            tol = max(0.05, abs(cand) * 0.03)
            for ev in evidence_nums:
                if abs(ev - cand) <= tol or abs(abs(ev) - abs(cand)) <= tol:
                    matched = True
                    break
            if matched:
                break
        if not matched and token not in suspicious:
            suspicious.append(token)
    return suspicious[:5]
