"""G7-G8 Five Data Quality Pillars, Point-in-Time Correctness and Incident Governance."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
import uuid

def detect_breaking_changes(previous: dict, current: dict) -> list[dict[str, str]]:
    """Compare two catalog snapshots and flag schema/contract breaking vs additive changes (G5/G7)."""
    changes: list[dict[str, str]] = []
    prev_views = previous.get("views", {})
    curr_views = current.get("views", {})

    for name, old in sorted(prev_views.items()):
        if name not in curr_views:
            changes.append({"severity": "breaking", "view": name, "kind": "view_removed",
                            "detail": f"Serving view '{name}' was removed"})
            continue
        new = curr_views[name]
        if old.get("scope") != new.get("scope"):
            changes.append({"severity": "breaking", "view": name, "kind": "scope_changed",
                            "detail": f"Scope changed from {old.get('scope')} to {new.get('scope')}"})
        if old.get("keys") != new.get("keys"):
            changes.append({"severity": "breaking", "view": name, "kind": "pk_changed",
                            "detail": f"Primary key changed from {old.get('keys')} to {new.get('keys')}"})
        old_cols = {c["name"]: c for c in old.get("columns", [])}
        new_cols = {c["name"]: c for c in new.get("columns", [])}
        for col, o_meta in sorted(old_cols.items()):
            if col not in new_cols:
                changes.append({"severity": "breaking", "view": name, "kind": "column_removed",
                                "detail": f"Column '{col}' removed from serving.{name}"})
            elif o_meta.get("unit") != "value" and o_meta.get("unit") != new_cols[col].get("unit"):
                changes.append({"severity": "breaking", "view": name, "kind": "unit_changed",
                                "detail": f"Column '{col}' unit changed from {o_meta.get('unit')} to {new_cols[col].get('unit')}"})
        for col in sorted(new_cols.keys() - old_cols.keys()):
            changes.append({"severity": "additive", "view": name, "kind": "column_added",
                            "detail": f"Column '{col}' added to serving.{name}"})

    for name in sorted(curr_views.keys() - prev_views.keys()):
        changes.append({"severity": "additive", "view": name, "kind": "view_added",
                        "detail": f"Serving view '{name}' added"})
    return changes

DEFAULT_OWNER = "crypto-quant-data"


@dataclass(frozen=True)
class QualityRule:
    rule_id: str
    pillar: str
    severity: str  # "error" (blocking) or "warn" (advisory with SLA)
    owner: str
    sla_hours: int
    description: str


@dataclass
class QualityIncident:
    incident_id: str
    rule_id: str
    pillar: str
    severity: str
    owner: str
    sla_hours: int
    scope: str
    status: str  # "open" | "resolved"
    detected_at_utc: str
    resolved_at_utc: str | None
    summary: str
    sample: list[dict[str, object]]

    def resolve(self, resolved_at: datetime | None = None) -> None:
        ts = (resolved_at or datetime.now(UTC)).astimezone(UTC)
        self.status = "resolved"
        self.resolved_at_utc = ts.isoformat()

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


GOVERNANCE_RULES: dict[str, QualityRule] = {
    "DQ-SCHEMA-01": QualityRule(
        "DQ-SCHEMA-01", "schema_contract", "error", DEFAULT_OWNER, 4,
        "Block breaking Serving schema changes (removed view/column, changed PK or unit)",
    ),
    "DQ-COMPLETE-01": QualityRule(
        "DQ-COMPLETE-01", "completeness", "error", DEFAULT_OWNER, 3,
        "Detect missing slots after listing_date_utc while separating pre_listing, not_applicable and zero values",
    ),
    "DQ-COMPLETE-02": QualityRule(
        "DQ-COMPLETE-02", "completeness", "warn", DEFAULT_OWNER, 3,
        "Allow degraded publish when isolated symbol gaps stay within coverage threshold (>=90%) and benchmark is intact",
    ),
    "DQ-ACCURACY-01": QualityRule(
        "DQ-ACCURACY-01", "accuracy", "error", DEFAULT_OWNER, 3,
        "Reject duplicate keys, unclosed candles, invalid OHLC bounds or negative volume/trades",
    ),
    "DQ-ACCURACY-02": QualityRule(
        "DQ-ACCURACY-02", "accuracy", "warn", DEFAULT_OWNER, 24,
        "Flag Binance vs OKX close divergence above threshold with sample and review SLA",
    ),
    "DQ-LATE-01": QualityRule(
        "DQ-LATE-01", "late_data", "warn", DEFAULT_OWNER, 24,
        "Track late-arriving revisions and enforce point-in-time availability cutoff",
    ),
}


def _to_utc_dt(value: datetime | date | str) -> datetime:
    if isinstance(value, datetime):
        if value.utcoffset() != timedelta(0):
            raise ValueError("Timestamp must be explicit UTC")
        return value.astimezone(UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _num(val) -> Decimal | None:
    if val is None:
        return None
    return val if isinstance(val, Decimal) else Decimal(str(val))


# 1. Pillar 1: Schema & Contract
def check_schema_contract(previous_catalog: dict, current_catalog: dict) -> dict[str, object]:
    changes = detect_breaking_changes(previous_catalog, current_catalog)
    breaking = [c for c in changes if c["severity"] == "breaking"]
    additive = [c for c in changes if c["severity"] == "additive"]
    return {
        "pillar": "schema_contract",
        "passed": len(breaking) == 0,
        "breaking_changes": breaking,
        "additive_changes": additive,
    }


# 2. Pillar 2: Completeness (missing vs pre_listing vs not_applicable vs zero_value)
def evaluate_completeness(
    rows: list[dict[str, object]],
    symbols: list[str],
    expected_slots: list[datetime],
    *,
    slot_field: str = "bar_ts",
    value_field: str = "close",
    listing_dates: dict[str, date] | None = None,
    not_applicable_symbols: set[str] | None = None,
) -> dict[str, object]:
    """Strictly distinguish missing data from pre-listing dates, N/A assets and true zeros."""
    listing_dates = listing_dates or {}
    na_set = set(not_applicable_symbols or ())
    slot_isos = [_to_utc_dt(s).isoformat() for s in expected_slots]
    by_key: dict[tuple[str, str], dict[str, object]] = {}
    for r in rows:
        by_key[(str(r["symbol"]), _to_utc_dt(r[slot_field]).isoformat())] = r

    counts = {"present": 0, "zero_value": 0, "missing": 0, "pre_listing": 0, "not_applicable": 0}
    missing_keys: list[dict[str, str]] = []
    for sym in sorted(symbols):
        listed = listing_dates.get(sym)
        for slot_dt, slot_iso in zip(expected_slots, slot_isos, strict=True):
            if sym in na_set:
                counts["not_applicable"] += 1
                continue
            if listed is not None and _to_utc_dt(slot_dt).date() < listed:
                counts["pre_listing"] += 1
                continue
            row = by_key.get((sym, slot_iso))
            if row is None or row.get(value_field) is None:
                counts["missing"] += 1
                missing_keys.append({"symbol": sym, "slot": slot_iso})
            else:
                val = _num(row.get(value_field))
                if val == 0:
                    counts["zero_value"] += 1
                else:
                    counts["present"] += 1

    applicable = counts["present"] + counts["zero_value"] + counts["missing"]
    ratio = (counts["present"] + counts["zero_value"]) / applicable if applicable else 1.0
    return {
        "pillar": "completeness",
        "passed": counts["missing"] == 0,
        "counts": counts,
        "completeness_ratio": round(ratio, 6),
        "missing_keys": missing_keys,
    }


# 3. Pillar 3: Accuracy (keys, closed candles, OHLCV bounds, cross-exchange reconciliation)
def evaluate_accuracy(
    rows: list[dict[str, object]],
    *,
    key_fields: tuple[str, ...] = ("symbol", "bar_ts"),
    check_ohlc: bool = True,
    cross_exchange_threshold: float = 0.01,
    now_utc: datetime | None = None,
) -> dict[str, object]:
    ref_now = _to_utc_dt(now_utc) if now_utc is not None else datetime.now(UTC)
    seen: set[tuple[object, ...]] = set()
    duplicates: list[dict[str, object]] = []
    ohlc_errors: list[dict[str, object]] = []
    unclosed: list[dict[str, object]] = []
    spread_warnings: list[dict[str, object]] = []

    for r in rows:
        key = tuple(_to_utc_dt(r[k]).isoformat() if isinstance(r.get(k), datetime) else r.get(k) for k in key_fields)
        if key in seen:
            duplicates.append(dict(zip(key_fields, key, strict=True)))
        seen.add(key)

        close_time = r.get("close_time")
        if close_time is not None and _to_utc_dt(close_time) > ref_now:
            unclosed.append({"symbol": r.get("symbol"), "close_time": str(close_time)})

        if check_ohlc and all(k in r for k in ("open", "high", "low", "close")):
            o, h, l_val, c = _num(r["open"]), _num(r["high"]), _num(r["low"]), _num(r["close"])
            vol = _num(r.get("quote_asset_volume", r.get("volume", 0)))
            trades = r.get("number_of_trades", 0)
            bad_price = any(v is None or v <= 0 for v in (o, h, l_val, c))
            bad_bounds = (not bad_price) and (l_val > min(o, c) or h < max(o, c) or l_val > h)
            bad_vol = (vol is not None and vol < 0) or (trades is not None and int(trades) < 0)
            if bad_price or bad_bounds or bad_vol:
                ohlc_errors.append({"symbol": r.get("symbol"), "slot": str(r.get(key_fields[-1]))})

        if r.get("okx_close") is not None and r.get("close") is not None:
            c = _num(r["close"])
            okx = _num(r["okx_close"])
            if c and c > 0 and okx is not None:
                spread = float(abs(okx - c) / c)
                if spread > cross_exchange_threshold:
                    spread_warnings.append({
                        "symbol": r.get("symbol"),
                        "slot": str(r.get(key_fields[-1])),
                        "close": float(c),
                        "okx_close": float(okx),
                        "spread": round(spread, 6),
                    })

    blocking = len(duplicates) + len(ohlc_errors) + len(unclosed)
    return {
        "pillar": "accuracy",
        "passed": blocking == 0,
        "duplicates": duplicates,
        "ohlc_errors": ohlc_errors,
        "unclosed_candles": unclosed,
        "spread_warnings": spread_warnings,
    }


# 4. Pillar 4: Late Data & Point-in-Time Correctness (G8)
def as_of_point_in_time(
    rows: list[dict[str, object]],
    *,
    as_of_utc: datetime,
    key_fields: tuple[str, ...] = ("symbol", "bar_ts"),
    event_field: str = "bar_ts",
    available_field: str = "_ingested_at",
) -> list[dict[str, object]]:
    """Return the exact state known at `as_of_utc` without leaking revisions received after `as_of_utc`."""
    cutoff = _to_utc_dt(as_of_utc)
    chosen: dict[tuple[object, ...], tuple[datetime, dict[str, object]]] = {}
    for row in rows:
        event_ts = _to_utc_dt(row[event_field])
        field = "available_at" if available_field == "_ingested_at" and "available_at" in row else available_field
        if row.get(field) is None:
            continue
        avail_ts = _to_utc_dt(row[field])
        if row.get("close_time") is not None and _to_utc_dt(row["close_time"]) > cutoff:
            continue
        if event_ts > cutoff or avail_ts > cutoff:
            continue
        key = tuple(_to_utc_dt(row[k]).isoformat() if isinstance(row.get(k), datetime) else row.get(k) for k in key_fields)
        prev = chosen.get(key)
        if prev and avail_ts == prev[0] and prev[1] != row:
            raise ValueError("Conflicting versions at the same availability time")
        if prev is None or avail_ts > prev[0]:
            chosen[key] = (avail_ts, row)
    return [chosen[k][1] for k in sorted(chosen)]


def detect_late_revisions(
    rows: list[dict[str, object]],
    *,
    key_fields: tuple[str, ...] = ("symbol", "bar_ts"),
    value_field: str = "close",
    available_field: str = "_ingested_at",
) -> list[dict[str, object]]:
    """Identify keys whose value changed across multiple receipt timestamps."""
    grouped: dict[tuple[object, ...], list[tuple[datetime, dict[str, object]]]] = {}
    for row in rows:
        key = tuple(_to_utc_dt(row[k]).isoformat() if isinstance(row.get(k), datetime) else row.get(k) for k in key_fields)
        grouped.setdefault(key, []).append((_to_utc_dt(row[available_field]), row))

    revisions: list[dict[str, object]] = []
    for key, versions in sorted(grouped.items()):
        ordered = sorted(versions, key=lambda item: item[0])
        if len(ordered) < 2:
            continue
        first_ts, first_row = ordered[0]
        last_ts, last_row = ordered[-1]
        if _num(first_row.get(value_field)) != _num(last_row.get(value_field)):
            revisions.append({
                "key": dict(zip(key_fields, key, strict=True)),
                "original_value": str(first_row.get(value_field)),
                "revised_value": str(last_row.get(value_field)),
                "first_received_utc": first_ts.isoformat(),
                "revised_received_utc": last_ts.isoformat(),
                "revision_lag_seconds": int((last_ts - first_ts).total_seconds()),
            })
    return revisions


# 5. Pillar 5: Quality Governance Gate & Incident Creation
def evaluate_quality_gate(
    *,
    scope: str,
    schema_result: dict[str, object] | None = None,
    completeness_result: dict[str, object] | None = None,
    accuracy_result: dict[str, object] | None = None,
    late_revisions: list[dict[str, object]] | None = None,
    symbol_coverage: dict[str, object] | None = None,
    degraded_min_coverage_pct: float = 90.0,
    now_utc: datetime | None = None,
) -> dict[str, object]:
    """Aggregate all 5 pillars into a 3-state publish gate (HEALTHY / DEGRADED / FAILED)."""
    ts = (_to_utc_dt(now_utc) if now_utc is not None else datetime.now(UTC)).isoformat()
    incidents: list[QualityIncident] = []

    def add(rule_id: str, summary: str, sample: list[dict[str, object]]) -> None:
        rule = GOVERNANCE_RULES[rule_id]
        incidents.append(QualityIncident(
            incident_id=f"inc-{uuid.uuid4().hex[:10]}",
            rule_id=rule.rule_id,
            pillar=rule.pillar,
            severity=rule.severity,
            owner=rule.owner,
            sla_hours=rule.sla_hours,
            scope=scope,
            status="open",
            detected_at_utc=ts,
            resolved_at_utc=None,
            summary=summary,
            sample=sample[:10],
        ))

    if schema_result and not schema_result["passed"]:
        add("DQ-SCHEMA-01", f"{len(schema_result['breaking_changes'])} breaking schema change(s)", schema_result["breaking_changes"])

    degraded_completeness = False
    if completeness_result and not completeness_result["passed"]:
        can_degrade = False
        if symbol_coverage is not None:
            cov_pct = float(symbol_coverage.get("coverage_pct", 0.0))
            benchmark_ok = bool(symbol_coverage.get("benchmark_ok", True))
            consistency_ok = bool(symbol_coverage.get("consistency_ok", True))
            can_degrade = cov_pct >= degraded_min_coverage_pct and benchmark_ok and consistency_ok
        if can_degrade:
            degraded_completeness = True
            degraded_syms = symbol_coverage.get("degraded_symbols", []) if symbol_coverage else []
            add(
                "DQ-COMPLETE-02",
                f"Degraded publish allowed ({symbol_coverage['healthy_symbols']}/{symbol_coverage['total_symbols']} symbols, "
                f"{symbol_coverage['coverage_pct']}% >= {degraded_min_coverage_pct}%): {degraded_syms}",
                completeness_result["missing_keys"],
            )
        else:
            add("DQ-COMPLETE-01", f"{completeness_result['counts']['missing']} missing slot(s) after listing", completeness_result["missing_keys"])

    if accuracy_result and not accuracy_result["passed"]:
        bad = accuracy_result["duplicates"] + accuracy_result["ohlc_errors"] + accuracy_result["unclosed_candles"]
        add("DQ-ACCURACY-01", f"{len(bad)} blocking accuracy violation(s)", bad)
    if accuracy_result and accuracy_result.get("spread_warnings"):
        add("DQ-ACCURACY-02", f"{len(accuracy_result['spread_warnings'])} cross-exchange spread warning(s)", accuracy_result["spread_warnings"])
    if late_revisions:
        add("DQ-LATE-01", f"{len(late_revisions)} late-arriving revision(s) recorded", late_revisions)

    blocking = [i for i in incidents if i.severity == "error"]
    warnings = [i for i in incidents if i.severity == "warn"]
    if blocking:
        publish_health = "FAILED"
    elif degraded_completeness:
        publish_health = "DEGRADED"
    else:
        publish_health = "HEALTHY"
    return {
        "scope": scope,
        "publish_allowed": len(blocking) == 0,
        "publish_health": publish_health,
        "blocking_count": len(blocking),
        "warning_count": len(warnings),
        "incidents": incidents,
    }
