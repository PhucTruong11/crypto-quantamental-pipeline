"""QuantVision AI Harness (v0.3.0-core): read-only grounded tools + BYOK API adapter."""
from web.backend.harness.contracts import (
    ALLOWED_PROVIDERS,
    ALLOWED_TOOLS,
    HARNESS_VERSION,
    PRESETS,
    PROMPT_REVISION,
    CopilotRequest,
    CopilotResponse,
    RequestContext,
    ToolCallRecord,
    ToolOutput,
    VersionContext,
)
from web.backend.harness.engine import QuantCopilotEngine
from web.backend.harness.providers import list_provider_models, ping_provider_key
from web.backend.harness.safety import InFlightDeduplicator, SlidingWindowRateLimiter
from web.backend.harness.snapshot_reader import (
    HarnessSnapshot,
    ReleaseKeyedToolCache,
    build_snapshot_from_payload,
    read_serving_harness_snapshot,
)
from web.backend.harness.tools import TOOL_DECLARATIONS

__all__ = [
    "ALLOWED_PROVIDERS",
    "ALLOWED_TOOLS",
    "CopilotRequest",
    "CopilotResponse",
    "HARNESS_VERSION",
    "HarnessSnapshot",
    "InFlightDeduplicator",
    "PRESETS",
    "PROMPT_REVISION",
    "QuantCopilotEngine",
    "ReleaseKeyedToolCache",
    "RequestContext",
    "SlidingWindowRateLimiter",
    "TOOL_DECLARATIONS",
    "ToolCallRecord",
    "ToolOutput",
    "VersionContext",
    "build_snapshot_from_payload",
    "list_provider_models",
    "ping_provider_key",
    "read_serving_harness_snapshot",
]
