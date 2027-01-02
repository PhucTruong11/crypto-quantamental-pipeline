"""Typed contracts, strict allowlists, and provenance models for QuantVision AI Harness."""
from __future__ import annotations

from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

HARNESS_VERSION = "ai-harness/v0.3.0-core"
PROMPT_REVISION = "quant-copilot-prompt/v1"

ALLOWED_TOOLS = frozenset({
    "explain_screener_score",
    "get_market_orderflow",
    "get_defi_and_options",
    "get_data_quality",
    "get_metric_definition",
    "get_sector_and_ranking",
    "get_risk_and_correlation",
    "screen_assets_by_filter",
})

# Strict HTTPS allowlist (SSRF defense). Clients select only by provider key, never arbitrary URLs.
ALLOWED_PROVIDERS: dict[str, dict[str, Any]] = {
    "gemini": {
        "label": "Google AI Studio (Gemini API)",
        "api_style": "gemini",
        "endpoint_template": "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
        "models_endpoint": "https://generativelanguage.googleapis.com/v1beta/models?pageSize=100",
        "default_model": "gemini-3.5-flash-lite",
        "models": [
            "gemini-3.5-flash-lite",
            "gemini-3.1-flash-lite",
            "gemini-flash-lite-latest",
            "gemini-3.5-flash",
            "gemini-3.8-flash",
            "gemma-4-26b-a4b-it",
        ],
    },
    "groq": {
        "label": "Groq Cloud (OpenAI-compatible)",
        "api_style": "openai",
        "endpoint_template": "https://api.groq.com/openai/v1/chat/completions",
        "models_endpoint": "https://api.groq.com/openai/v1/models",
        "default_model": "openai/gpt-oss-20b",
        "models": [
            "openai/gpt-oss-20b",
            "qwen/qwen3.8-27b",
            "openai/gpt-oss-120b",
        ],
    },
    "xai": {
        "label": "xAI Grok API",
        "api_style": "openai",
        "endpoint_template": "https://api.x.ai/v1/chat/completions",
        "models_endpoint": "https://api.x.ai/v1/models",
        "default_model": "grok-3-mini",
        "models": ["grok-3-mini", "grok-3"],
    },
    "openrouter": {
        "label": "OpenRouter",
        "api_style": "openai",
        "endpoint_template": "https://openrouter.ai/api/v1/chat/completions",
        "models_endpoint": "https://openrouter.ai/api/v1/models",
        "default_model": "google/gemini-2.5-flash-lite",
        "models": ["google/gemini-2.5-flash-lite", "meta-llama/llama-3.3-70b-instruct:free"],
    },
    "openai": {
        "label": "OpenAI API",
        "api_style": "openai",
        "endpoint_template": "https://api.openai.com/v1/chat/completions",
        "models_endpoint": "https://api.openai.com/v1/models",
        "default_model": "gpt-4.1-mini",
        "models": ["gpt-4.1-mini", "gpt-4o-mini"],
    },
}

PRESETS: list[dict[str, str]] = [
    {
        "id": "explain_screener",
        "label_vi": "Giải thích điểm & nhân tố Screener",
        "label_en": "Explain Screener score & factors",
        "tool": "explain_screener_score",
    },
    {
        "id": "market_orderflow",
        "label_vi": "Dòng tiền & Orderflow 24h",
        "label_en": "24h Market & Orderflow",
        "tool": "get_market_orderflow",
    },
    {
        "id": "defi_options",
        "label_vi": "Chỉ số DeFi & Quyền chọn Deribit",
        "label_en": "DeFi fundamentals & Deribit options",
        "tool": "get_defi_and_options",
    },
    {
        "id": "data_quality",
        "label_vi": "Độ mới dữ liệu & sức khỏe release",
        "label_en": "Data freshness & release health",
        "tool": "get_data_quality",
    },
    {
        "id": "sector_ranking",
        "label_vi": "Xếp hạng ngành & Top Screener",
        "label_en": "Sector strength & Top Screener",
        "tool": "get_sector_and_ranking",
    },
    {
        "id": "metric_glossary",
        "label_vi": "Định nghĩa chỉ số & quy tắc tính",
        "label_en": "Metric definitions & scoring rules",
        "tool": "get_metric_definition",
    },
    {
        "id": "risk_correlation",
        "label_vi": "Rủi ro VaR, Drawdown & Tương quan",
        "label_en": "Risk VaR, Drawdown & Correlation",
        "tool": "get_risk_and_correlation",
    },
    {
        "id": "asset_filter",
        "label_vi": "Lọc tài sản đa điều kiện",
        "label_en": "Multi-factor asset screen",
        "tool": "screen_assets_by_filter",
    },
]


class ChatTurn(BaseModel):
    """Compact conversation turn; excludes raw data dumps to bound token usage."""

    model_config = ConfigDict(extra="forbid")

    role: Literal["user", "assistant"]
    content: str = Field(..., min_length=1, max_length=600)


class CopilotRequest(BaseModel):
    """Bounded user request accepted by /api/copilot/ask and /api/copilot/stream."""

    model_config = ConfigDict(extra="forbid")

    question: str = Field(default="", max_length=1200)
    preset_id: str | None = Field(default=None, max_length=64)
    symbol: str | None = Field(default=None, max_length=24)
    compare_symbol: str | None = Field(default=None, max_length=24)
    hours: int | None = Field(default=None, ge=1, le=168)
    active_view: str | None = Field(default=None, max_length=32)
    language: Literal["vi", "en"] = "vi"
    history: list[ChatTurn] = Field(default_factory=list, max_length=4)


class RequestContext(BaseModel):
    """Correlation and bounded execution budgets for one Copilot turn."""

    model_config = ConfigDict(frozen=True)

    request_id: str = Field(default_factory=lambda: uuid4().hex[:16])
    timeout_ms: int = Field(default=20_000, ge=1_000, le=60_000)
    tool_call_budget: int = Field(default=4, ge=1, le=4)


class VersionContext(BaseModel):
    """Server-attached code and data provenance; never fabricated by the LLM."""

    harness_version: str = HARNESS_VERSION
    prompt_revision: str = PROMPT_REVISION
    source: Literal["serving", "preview"] = "serving"
    provider: str = "deterministic"
    model: str = "rule-engine"
    release_ids: dict[str, str] = Field(default_factory=dict)
    cutoffs: dict[str, str] = Field(default_factory=dict)
    publish_health: dict[str, str] = Field(default_factory=dict)


class ToolOutput(BaseModel):
    """Verified deterministic evidence returned by a registered read-only tool."""

    tool_name: str
    status: Literal["ok", "rejected", "partial", "unavailable"]
    title: str
    metrics: dict[str, Any] = Field(default_factory=dict)
    rows: list[dict[str, Any]] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    sources: list[str] = Field(default_factory=list)
    summary_vi: str = ""
    summary_en: str = ""


class ToolCallRecord(BaseModel):
    """Auditable record of each tool actually executed by Python."""

    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    status: Literal["ok", "rejected", "partial", "unavailable"]
    cached: bool = False
    duration_ms: float = 0.0
    warnings: list[str] = Field(default_factory=list)


class CopilotResponse(BaseModel):
    """Structured grounded response returned to the QuantVision UI."""

    request_id: str
    mode: Literal["deterministic", "llm_grounded", "fallback_deterministic", "rejected"]
    answer: str
    warnings: list[str] = Field(default_factory=list)
    evidence: list[ToolOutput] = Field(default_factory=list)
    tool_calls: list[ToolCallRecord] = Field(default_factory=list)
    citations: list[dict[str, Any]] = Field(default_factory=list)
    related_links: list[dict[str, Any]] = Field(default_factory=list)
    follow_ups: list[dict[str, str]] = Field(default_factory=list)
    chart_specs: list[dict[str, Any]] = Field(default_factory=list)
    versions: VersionContext
    token_usage: dict[str, int] = Field(default_factory=dict)
    latency_ms: float = 0.0
    fallback_reason: str | None = None
