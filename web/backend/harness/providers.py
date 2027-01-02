"""Zero-dependency HTTPS BYOK adapter for Gemini native and OpenAI-compatible LLM APIs."""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import random
import ssl
from time import perf_counter, sleep
from typing import Any, Callable, Mapping
import urllib.error
import urllib.request

from web.backend.harness.contracts import ALLOWED_PROVIDERS
from web.backend.harness.safety import ProviderPolicyError, redact_secrets, validate_provider_and_model

MAX_RESPONSE_BYTES = 131_072
MAX_MODEL_LIST_BYTES = 2_097_152
DEFAULT_USER_AGENT = "QuantVision-Copilot/0.3 (HTTPS API Client)"
MAX_RETRY_AFTER_WAIT_SECONDS = 3.0
_GEMINI_NON_CHAT_TOKENS = (
    "embedding", "imagen", "veo", "tts", "aqa", "robotics",
    "image", "transcribe", "lyria", "nano-banana", "computer-use", "deep-research", "antigravity",
)
_OPENAI_NON_CHAT_TOKENS = (
    "whisper", "tts", "orpheus", "guard", "safeguard", "embed", "dall-e",
    "moderation", "transcribe", "audio", "realtime", "sora", "babbage", "davinci",
)


@dataclass(frozen=True)
class LLMCallResult:
    text: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    finish_reason: str = "stop"
    usage: dict[str, int] = field(default_factory=dict)


class LLMProviderError(RuntimeError):
    """Safe, credential-free error from an upstream BYOK provider."""

    def __init__(self, code: str, message: str, *, retry_after: float | None = None) -> None:
        super().__init__(redact_secrets(message))
        self.code = code
        self.retry_after = retry_after


def parse_retry_after_seconds(headers: Mapping[str, str] | None) -> float | None:
    """Parse numeric Retry-After header (delta-seconds only); returns None if absent or invalid."""
    if not headers:
        return None
    raw = None
    for k, v in headers.items():
        if k.lower() == "retry-after":
            raw = v
            break
    if raw is None:
        return None
    try:
        secs = float(str(raw).strip())
    except ValueError:
        return None
    if secs != secs or secs < 0:
        return None
    return secs


def compute_backoff_delay(
    attempt: int,
    *,
    base_seconds: float = 0.6,
    max_seconds: float = MAX_RETRY_AFTER_WAIT_SECONDS,
    retry_after: float | None = None,
    rand: Callable[[], float] = random.random,
) -> float | None:
    """Compute equal-jitter backoff delay for HTTP 429; returns None when Retry-After exceeds cap."""
    if retry_after is not None and retry_after > max_seconds:
        return None
    step = min(base_seconds * (2 ** max(0, attempt - 1)), max_seconds) * (0.5 + 0.5 * rand())
    if retry_after is not None:
        step = max(step, retry_after)
    return min(step, max_seconds)


TransportFn = Callable[[str, dict[str, str], bytes, float], tuple[int, bytes]]


def _default_https_transport(
    url: str,
    headers: dict[str, str],
    body: bytes,
    timeout_s: float,
) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    ctx = ssl.create_default_context()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s, context=ctx) as resp:
            raw = resp.read(MAX_RESPONSE_BYTES + 1)
            if len(raw) > MAX_RESPONSE_BYTES:
                raise LLMProviderError("response_too_large", "Provider response exceeded safety limit.")
            return int(resp.status), raw
    except urllib.error.HTTPError as exc:
        code_map = {401: "auth_error", 403: "auth_error", 404: "model_not_found", 429: "rate_limited"}
        err_code = code_map.get(exc.code, "upstream_http_error")
        detail = ""
        try:
            raw_err = exc.read(1024).decode("utf-8", "replace")
            parsed_err = json.loads(raw_err)
            if isinstance(parsed_err, dict):
                err_obj = parsed_err.get("error")
                if isinstance(err_obj, dict) and isinstance(err_obj.get("message"), str):
                    detail = f": {err_obj['message'][:180]}"
        except Exception:
            detail = ""
        retry_after = parse_retry_after_seconds(exc.headers) if exc.code == 429 else None
        raise LLMProviderError(
            err_code,
            f"Provider returned HTTP {exc.code}{detail}",
            retry_after=retry_after,
        ) from None
    except TimeoutError:
        raise LLMProviderError("timeout", "Provider request timed out.") from None
    except urllib.error.URLError:
        raise LLMProviderError("network_error", "Could not reach upstream LLM provider.") from None


def _build_gemini_payload(
    system_prompt: str,
    messages: list[dict[str, str]],
    tools: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    contents = [
        {
            "role": "model" if msg["role"] == "assistant" else "user",
            "parts": [{"text": msg["content"]}],
        }
        for msg in messages
    ]
    payload: dict[str, Any] = {
        "systemInstruction": {"parts": [{"text": system_prompt}]},
        "contents": contents,
        "generationConfig": {"temperature": 0.1, "maxOutputTokens": 1800},
    }
    if tools:
        payload["tools"] = [{"functionDeclarations": tools}]
    return payload


def _parse_gemini_response(data: dict[str, Any]) -> LLMCallResult:
    candidates = data.get("candidates") or []
    if not candidates:
        raise LLMProviderError("empty_response", "Gemini returned no candidates.")
    first = candidates[0]
    parts = ((first.get("content") or {}).get("parts")) or []
    text_chunks: list[str] = []
    tool_calls: list[dict[str, Any]] = []
    for part in parts:
        if isinstance(part, dict):
            if part.get("thought") is True:
                continue
            if "text" in part and isinstance(part["text"], str):
                text_chunks.append(part["text"])
            fc = part.get("functionCall")
            if isinstance(fc, dict) and isinstance(fc.get("name"), str):
                args = fc.get("args") if isinstance(fc.get("args"), dict) else {}
                tool_calls.append({"name": fc["name"], "arguments": args})
    meta = data.get("usageMetadata") or {}
    usage = {
        "prompt_tokens": int(meta.get("promptTokenCount") or 0),
        "completion_tokens": int(meta.get("candidatesTokenCount") or 0),
    }
    return LLMCallResult(
        text="\n".join(text_chunks).strip(),
        tool_calls=tool_calls,
        finish_reason=str(first.get("finishReason") or "STOP").lower(),
        usage=usage,
    )


def _build_openai_payload(
    model: str,
    system_prompt: str,
    messages: list[dict[str, str]],
    tools: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    chat_messages = [{"role": "system", "content": system_prompt}, *messages]
    payload: dict[str, Any] = {
        "model": model,
        "messages": chat_messages,
        "temperature": 0.1,
        "max_tokens": 1800,
    }
    if tools:
        payload["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": t["name"],
                    "description": t["description"],
                    "parameters": t["parameters"],
                },
            }
            for t in tools
        ]
        payload["tool_choice"] = "auto"
    return payload


def _parse_openai_response(data: dict[str, Any]) -> LLMCallResult:
    choices = data.get("choices") or []
    if not choices:
        raise LLMProviderError("empty_response", "Provider returned no choices.")
    first = choices[0]
    msg = first.get("message") or {}
    text = msg.get("content") if isinstance(msg.get("content"), str) else ""
    tool_calls: list[dict[str, Any]] = []
    for tc in msg.get("tool_calls") or []:
        fn = tc.get("function") if isinstance(tc, dict) else None
        if not isinstance(fn, dict) or not isinstance(fn.get("name"), str):
            continue
        raw_args = fn.get("arguments", "{}")
        if isinstance(raw_args, str):
            try:
                parsed = json.loads(raw_args) if raw_args.strip() else {}
            except json.JSONDecodeError:
                parsed = {}
        elif isinstance(raw_args, dict):
            parsed = raw_args
        else:
            parsed = {}
        if not isinstance(parsed, dict):
            parsed = {}
        tool_calls.append({"name": fn["name"], "arguments": parsed})
    raw_usage = data.get("usage") or {}
    usage = {
        "prompt_tokens": int(raw_usage.get("prompt_tokens") or 0),
        "completion_tokens": int(raw_usage.get("completion_tokens") or 0),
    }
    return LLMCallResult(
        text=text.strip(),
        tool_calls=tool_calls,
        finish_reason=str(first.get("finish_reason") or "stop").lower(),
        usage=usage,
    )


def call_llm(
    *,
    provider: str,
    model: str | None,
    api_key: str,
    system_prompt: str,
    messages: list[dict[str, str]],
    tools: list[dict[str, Any]] | None = None,
    timeout_s: float = 20.0,
    transport: TransportFn | None = None,
    max_rate_limit_retries: int = 1,
    sleep_fn: Callable[[float], None] = sleep,
) -> LLMCallResult:
    """Invoke an allowlisted BYOK LLM endpoint using HTTPS headers (key never in URL).

    Automatically performs up to ``max_rate_limit_retries`` bounded jittered retry on HTTP 429
    when ``Retry-After`` is absent or <= ``MAX_RETRY_AFTER_WAIT_SECONDS`` (3s).
    """
    prov_key, api_style, resolved_model, url = validate_provider_and_model(provider, model)
    clean_key = (api_key or "").strip()
    if not clean_key:
        raise LLMProviderError("missing_api_key", "API key is empty.")

    if api_style == "gemini":
        payload = _build_gemini_payload(system_prompt, messages, tools)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": DEFAULT_USER_AGENT,
            "x-goog-api-key": clean_key,
        }
    else:
        payload = _build_openai_payload(resolved_model, system_prompt, messages, tools)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": DEFAULT_USER_AGENT,
            "Authorization": f"Bearer {clean_key}",
        }
        if prov_key == "openrouter":
            headers["HTTP-Referer"] = "https://quantvision.duckdns.org"
            headers["X-Title"] = "QuantVision Copilot"

    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    send = transport or _default_https_transport

    attempt = 0
    while True:
        attempt += 1
        try:
            status, raw = send(url, headers, body, timeout_s)
            break
        except LLMProviderError as exc:
            if exc.code == "rate_limited" and attempt <= max_rate_limit_retries:
                delay = compute_backoff_delay(attempt, retry_after=exc.retry_after)
                if delay is not None:
                    sleep_fn(delay)
                    continue
            raise

    if status < 200 or status >= 300:
        raise LLMProviderError("upstream_http_error", f"Provider returned HTTP {status}.")
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise LLMProviderError("invalid_response", "Provider returned invalid JSON.") from None

    return _parse_gemini_response(parsed) if api_style == "gemini" else _parse_openai_response(parsed)


def ping_provider_key(
    *,
    provider: str,
    model: str | None,
    api_key: str,
    timeout_s: float = 12.0,
    transport: TransportFn | None = None,
) -> dict[str, Any]:
    """Run a minimal read-only connectivity ping for a BYOK provider key (no secrets returned)."""
    start = perf_counter()
    try:
        prov_key, _, resolved_model, _ = validate_provider_and_model(provider, model)
        call_llm(
            provider=prov_key,
            model=resolved_model,
            api_key=api_key,
            system_prompt="Reply with OK.",
            messages=[{"role": "user", "content": "ping"}],
            tools=None,
            timeout_s=timeout_s,
            transport=transport,
        )
        return {
            "ok": True,
            "provider": prov_key,
            "model": resolved_model,
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }
    except ProviderPolicyError as exc:
        return {
            "ok": False,
            "code": exc.code,
            "message": redact_secrets(str(exc)),
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }
    except LLMProviderError as exc:
        return {
            "ok": False,
            "code": exc.code,
            "message": redact_secrets(str(exc)),
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }


GetJsonFn = Callable[[str, dict[str, str], float], dict[str, Any]]


def _default_get_json(url: str, headers: dict[str, str], timeout_s: float) -> dict[str, Any]:
    req = urllib.request.Request(url, headers=headers, method="GET")
    ctx = ssl.create_default_context()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s, context=ctx) as resp:
            raw = resp.read(MAX_MODEL_LIST_BYTES + 1)
            if len(raw) > MAX_MODEL_LIST_BYTES:
                raw = raw[:MAX_MODEL_LIST_BYTES]
            return json.loads(raw.decode("utf-8", "replace"))
    except urllib.error.HTTPError as exc:
        code_map = {401: "auth_error", 403: "auth_error", 429: "rate_limited"}
        err_code = code_map.get(exc.code, "upstream_http_error")
        raise LLMProviderError(err_code, f"Provider returned HTTP {exc.code}.") from None
    except TimeoutError:
        raise LLMProviderError("timeout", "Provider model list request timed out.") from None
    except (urllib.error.URLError, json.JSONDecodeError):
        raise LLMProviderError("network_error", "Could not fetch model list from provider.") from None


def list_provider_models(
    *,
    provider: str,
    api_key: str,
    timeout_s: float = 12.0,
    getter: GetJsonFn | None = None,
) -> dict[str, Any]:
    """Fetch live chat-capable models enabled on the user's BYOK key (SSRF-allowlisted)."""
    start = perf_counter()
    try:
        prov_key, api_style, _, _ = validate_provider_and_model(provider, None)
        clean_key = (api_key or "").strip()
        if not clean_key:
            raise LLMProviderError("missing_api_key", "API key is empty.")
        spec = ALLOWED_PROVIDERS[prov_key]
        url = str(spec.get("models_endpoint") or "")
        if not url.startswith("https://"):
            raise ProviderPolicyError("insecure_endpoint", "Models endpoint must use HTTPS.")

        headers = {"Accept": "application/json", "User-Agent": DEFAULT_USER_AGENT}
        if api_style == "gemini":
            headers["x-goog-api-key"] = clean_key
        else:
            headers["Authorization"] = f"Bearer {clean_key}"
            if prov_key == "openrouter":
                headers["HTTP-Referer"] = "https://quantvision.duckdns.org"
                headers["X-Title"] = "QuantVision Copilot"

        fetch = getter or _default_get_json
        data = fetch(url, headers, timeout_s)
        models: list[str] = []
        if api_style == "gemini":
            for item in data.get("models") or []:
                if not isinstance(item, dict):
                    continue
                methods = item.get("supportedGenerationMethods") or []
                if "generateContent" not in methods:
                    continue
                model_id = str(item.get("name") or "").removeprefix("models/")
                if not model_id or any(tok in model_id.lower() for tok in _GEMINI_NON_CHAT_TOKENS):
                    continue
                models.append(model_id)
        else:
            for item in data.get("data") or []:
                if not isinstance(item, dict):
                    continue
                model_id = str(item.get("id") or "")
                low = model_id.lower()
                if not model_id or any(tok in low for tok in _OPENAI_NON_CHAT_TOKENS):
                    continue
                models.append(model_id)

        unique_models = sorted(set(models))[:120]
        return {
            "ok": True,
            "provider": prov_key,
            "models": unique_models,
            "count": len(unique_models),
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }
    except ProviderPolicyError as exc:
        return {
            "ok": False,
            "code": exc.code,
            "message": redact_secrets(str(exc)),
            "models": [],
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }
    except LLMProviderError as exc:
        return {
            "ok": False,
            "code": exc.code,
            "message": redact_secrets(str(exc)),
            "models": [],
            "latency_ms": round((perf_counter() - start) * 1000, 1),
        }
