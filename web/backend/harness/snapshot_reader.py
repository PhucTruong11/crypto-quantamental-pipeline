"""Consistent read-only snapshot loader and release-keyed tool result cache."""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime
import json
from threading import Lock
from typing import Any

from dashboard import data
from web.backend.harness.contracts import ToolOutput

# Parameterized/fixed read-only allowlist query for full 6-factor screener attribution.
SCREENER_DETAIL_QUERY = """
select symbol, sector, is_active, as_of_dt as day, close, ret_7d, ret_30d, vol_30d_ann,
       quote_vol_30d_avg, avg_taker_buy_7d, beta_vs_btc_30d as beta, residual_return_30d,
       fundamental_snapshot_dt as snapshot, fundamental_age_days, fundamental_freshness as freshness,
       tvl_usd, fees_30d_usd, revenue_30d_usd, fee_tvl_ann, fundamental_tier,
       rank_momentum, rank_taker_flow, rank_liquidity, rank_low_vol, rank_fees, rank_fee_tvl,
       factors_available as factors, data_completeness, composite_score_weighted as score,
       strict_fundamental_score, ranking_status as status, sector_rank as position
from serving.screener_score
where is_active
order by symbol
limit 101
""".strip()


@dataclass(frozen=True)
class HarnessSnapshot:
    """Single atomic read-only view of Serving (or local Preview) for one Copilot turn."""

    source: str
    revision_key: str
    payload: dict[str, Any]
    screener_details: dict[str, dict[str, Any]] = field(default_factory=dict)
    loaded_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @property
    def symbols(self) -> frozenset[str]:
        return frozenset(
            str(row["symbol"]).upper()
            for row in self.payload.get("assets", [])
            if row.get("symbol")
        )

    @property
    def lineage(self) -> dict[str, dict[str, Any]]:
        raw = self.payload.get("lineage")
        return raw if isinstance(raw, dict) else {}

    @property
    def cutoffs(self) -> dict[str, str]:
        raw = self.payload.get("cutoffs")
        return raw if isinstance(raw, dict) else {}


def build_snapshot_from_payload(
    payload: dict[str, Any],
    *,
    source: str = "preview",
    revision: Any = None,
    screener_details: list[dict[str, Any]] | None = None,
) -> HarnessSnapshot:
    """Wrap an already-loaded dashboard payload into an immutable HarnessSnapshot."""
    detail_map: dict[str, dict[str, Any]] = {}
    if screener_details:
        for row in screener_details:
            sym = str(row.get("symbol", "")).upper()
            if sym:
                detail_map[sym] = dict(row)
    else:
        for row in payload.get("assets", []):
            sym = str(row.get("symbol", "")).upper()
            if sym and any(k.startswith("rank_") for k in row):
                detail_map[sym] = dict(row)

    if revision is not None:
        rev_key = repr(revision)
    else:
        rev_key = f"{source}:{payload.get('release', 'unknown')}:{len(payload.get('bars', []))}"

    return HarnessSnapshot(
        source="preview" if payload.get("preview") or source == "preview" else "serving",
        revision_key=rev_key,
        payload=payload,
        screener_details=detail_map,
    )


def read_serving_harness_snapshot(db, previous_revision: Any = None) -> tuple[Any, HarnessSnapshot | None]:
    """Read Serving views + full 6-factor screener detail in ONE REPEATABLE READ transaction."""
    from psycopg.rows import dict_row

    with db.transaction(), db.cursor(row_factory=dict_row) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("select table_name from information_schema.tables where table_schema='serving'")
        tables = {row["table_name"] for row in cur}
        if "screener_score" not in tables:
            return None, None

        revision = None
        cutoffs: dict[str, str] = {}
        lineage: dict[str, dict[str, Any]] = {}
        if "serving_releases" in tables:
            releases = list(cur.execute(
                "SELECT scope, release_id, published_seq, checksum_sha256, as_of_utc, "
                "published_at, source_hourly_release_id, row_counts "
                "FROM serving.serving_releases WHERE is_current AND status='PUBLISHED' ORDER BY scope"
            ))
            cutoffs = {r["scope"]: data.display_value(r["as_of_utc"]) for r in releases}
            health_by_scope: dict[str, dict[str, Any]] = {}
            if "release_health" in tables:
                for hr in cur.execute(
                    "SELECT scope, publish_health, coverage_summary "
                    "FROM serving.release_health WHERE is_current AND status='PUBLISHED'"
                ):
                    health_by_scope[hr["scope"]] = hr
            for r in releases:
                entry = {
                    key: data.display_value(r.get(key))
                    for key in (
                        "release_id",
                        "published_seq",
                        "published_at",
                        "source_hourly_release_id",
                        "checksum_sha256",
                        "row_counts",
                    )
                }
                hr = health_by_scope.get(r["scope"])
                if hr:
                    if hr.get("publish_health"):
                        entry["publish_health"] = hr["publish_health"]
                    if isinstance(hr.get("coverage_summary"), dict) and hr["coverage_summary"]:
                        entry["coverage"] = hr["coverage_summary"]
                lineage[r["scope"]] = entry

            if releases and ("option_chain" not in tables or "deribit_snapshot" in tables):
                active = tuple(
                    (r["scope"], r["release_id"], r["published_seq"], r["checksum_sha256"], r["as_of_utc"])
                    for r in releases
                )
                slot = None
                if "option_chain" in tables:
                    slot = cur.execute("SELECT slot FROM serving.deribit_snapshot").fetchone()["slot"]
                    lineage["deribit"] = {"slot": data.display_value(slot)}
                revision = (frozenset(tables), active, slot)
                if previous_revision is not None and previous_revision == revision:
                    return revision, None

        queries = dict(data.QUERIES)
        for key, table in (
            ("ops", "pipeline_health"),
            ("hourly_bars", "fact_price_1h"),
            ("flow", "feature_orderflow_1h"),
            ("options", "option_chain"),
            ("hourly_days", "feature_orderflow_daily"),
            ("defi_history", "fact_defillama_history"),
        ):
            if table in tables:
                queries[key] = data.OPTIONAL[key]

        rows = {name: data.records(cur.execute(sql)) for name, sql in queries.items()}
        screener_rows = data.records(cur.execute(SCREENER_DETAIL_QUERY))

    payload = {
        **rows,
        "cutoffs": cutoffs,
        "lineage": lineage,
        "preview": False,
        "release": rows["quality"][0]["last_day"] if rows.get("quality") else "",
    }
    return revision, build_snapshot_from_payload(
        payload,
        source="serving",
        revision=revision,
        screener_details=screener_rows,
    )


class ReleaseKeyedToolCache:
    """Bounded LRU cache for deterministic tool outputs keyed by Serving release revision."""

    def __init__(self, max_entries: int = 128) -> None:
        self.max_entries = max_entries
        self._lock = Lock()
        self._store: OrderedDict[str, ToolOutput] = OrderedDict()

    @staticmethod
    def _make_key(revision_key: str, tool_name: str, arguments: dict[str, Any]) -> str:
        encoded = json.dumps(arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        return f"{revision_key}|{tool_name}|{encoded}"

    def get(self, revision_key: str, tool_name: str, arguments: dict[str, Any]) -> ToolOutput | None:
        key = self._make_key(revision_key, tool_name, arguments)
        with self._lock:
            item = self._store.get(key)
            if item is not None:
                self._store.move_to_end(key)
            return item

    def set(
        self,
        revision_key: str,
        tool_name: str,
        arguments: dict[str, Any],
        output: ToolOutput,
    ) -> None:
        key = self._make_key(revision_key, tool_name, arguments)
        with self._lock:
            self._store[key] = output
            self._store.move_to_end(key)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()
