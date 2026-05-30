from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import os
from statistics import mean

from app.models import (
    Anomaly,
    AnomalyResponse,
    FunnelResponse,
    FunnelStep,
    HeatmapResponse,
    HeatmapZone,
    MetricsResponse,
    Severity,
    ZoneDwell,
)
from app.storage import fetch_events, load_pos_transactions, parse_dt

BILLING_ZONES = {"BILLING", "BILLING_COUNTER", "POS", "QUEUE"}
DEFAULT_CONVERSION_BASELINE = float(os.getenv("CONVERSION_BASELINE", "0.22"))


def _dt(row: object) -> datetime:
    return parse_dt(row["timestamp"])  # type: ignore[index]


def _is_customer(row: object) -> bool:
    return not bool(row["is_staff"])  # type: ignore[index]


def _session_key(row: object) -> str:
    metadata = row["metadata"]  # type: ignore[index]
    # Metadata stays JSON in storage; visitor_id is already visit/session scoped in pipeline.
    return row["visitor_id"]  # type: ignore[index]


def _events_by_session(rows: list[object]) -> dict[str, list[object]]:
    sessions: dict[str, list[object]] = defaultdict(list)
    for row in rows:
        if _is_customer(row):
            sessions[_session_key(row)].append(row)
    return sessions


def _active_rows(rows: list[object]) -> list[object]:
    if not rows:
        return []
    latest_date = max(_dt(row).date() for row in rows)
    return [row for row in rows if _dt(row).date() == latest_date]


def _active_date(rows: list[object]) -> str:
    if not rows:
        return datetime.now(timezone.utc).date().isoformat()
    return max(_dt(row).date() for row in rows).isoformat()


def _active_dates(rows: list[object]) -> set[object]:
    return {_dt(row).date() for row in rows}


def _transactions_for(store_id: str, dates: set[object] | None = None) -> list[dict[str, object]]:
    transactions = [
        txn
        for txn in load_pos_transactions()
        if txn["store_id"] == store_id and float(txn["basket_value_inr"]) > 0
    ]
    if dates is None:
        return transactions
    return [
        txn
        for txn in transactions
        if isinstance(txn["timestamp"], datetime) and txn["timestamp"].date() in dates
    ]


def converted_sessions(store_id: str, rows: list[object]) -> set[str]:
    transactions = _transactions_for(store_id, _active_dates(rows))
    billing_by_session: dict[str, list[datetime]] = defaultdict(list)
    for row in rows:
        if not _is_customer(row):
            continue
        event_type = row["event_type"]  # type: ignore[index]
        zone_id = (row["zone_id"] or "").upper()  # type: ignore[index]
        if event_type == "BILLING_QUEUE_JOIN" or zone_id in BILLING_ZONES:
            billing_by_session[_session_key(row)].append(_dt(row))

    converted: set[str] = set()
    for txn in transactions:
        txn_time = txn["timestamp"]
        assert isinstance(txn_time, datetime)
        window_start = txn_time - timedelta(minutes=5)
        for session_id, touches in billing_by_session.items():
            if any(window_start <= touch <= txn_time for touch in touches):
                converted.add(session_id)
                break
    return converted


def _queue_depth(rows: list[object]) -> int:
    latest_reported: tuple[datetime, int] | None = None
    for row in rows:
        if not _is_customer(row) or row["event_type"] != "BILLING_QUEUE_JOIN":  # type: ignore[index]
            continue
        metadata = row["metadata"]  # type: ignore[index]
        try:
            payload = json.loads(metadata) if isinstance(metadata, str) else metadata
            depth = payload.get("queue_depth") if isinstance(payload, dict) else None
        except Exception:
            depth = None
        if isinstance(depth, int):
            timestamp = _dt(row)
            if latest_reported is None or timestamp >= latest_reported[0]:
                latest_reported = (timestamp, depth)
    if latest_reported is not None:
        return max(latest_reported[1], 0)

    joins = sum(
        1
        for row in rows
        if _is_customer(row) and row["event_type"] == "BILLING_QUEUE_JOIN"  # type: ignore[index]
    )
    abandons = sum(
        1
        for row in rows
        if _is_customer(row) and row["event_type"] == "BILLING_QUEUE_ABANDON"  # type: ignore[index]
    )
    return max(joins - abandons, 0)


def _daily_conversion_average(store_id: str, rows: list[object], current_date: object) -> float | None:
    daily_rows: dict[object, list[object]] = defaultdict(list)
    for row in rows:
        day = _dt(row).date()
        if day < current_date:
            daily_rows[day].append(row)
    rates: list[float] = []
    for day_rows in daily_rows.values():
        sessions = _events_by_session(day_rows)
        if sessions:
            rates.append(len(converted_sessions(store_id, day_rows)) / len(sessions))
    return mean(rates) if rates else None


def compute_metrics(store_id: str) -> MetricsResponse:
    all_rows = fetch_events(store_id)
    rows = _active_rows(all_rows)
    sessions = _events_by_session(rows)
    session_ids = set(sessions)
    converted = converted_sessions(store_id, rows)
    purchases = len(_transactions_for(store_id, _active_dates(rows)))

    dwell_by_zone: dict[str, list[int]] = defaultdict(list)
    for row in rows:
        if _is_customer(row) and row["event_type"] == "ZONE_DWELL" and row["zone_id"]:  # type: ignore[index]
            dwell_by_zone[row["zone_id"]].append(row["dwell_ms"] or 0)  # type: ignore[index]

    queue_depth = _queue_depth(rows)

    joins = {
        _session_key(row)
        for row in rows
        if _is_customer(row) and row["event_type"] == "BILLING_QUEUE_JOIN"  # type: ignore[index]
    }
    abandons = {
        _session_key(row)
        for row in rows
        if _is_customer(row) and row["event_type"] == "BILLING_QUEUE_ABANDON"  # type: ignore[index]
    }
    abandonment_rate = round(len(abandons) / len(joins), 4) if joins else 0.0

    return MetricsResponse(
        store_id=store_id,
        date=_active_date(rows),
        unique_visitors=len(session_ids),
        purchases=purchases,
        converted_visitors=len(converted),
        conversion_rate=round(len(converted) / len(session_ids), 4) if session_ids else 0.0,
        average_dwell_per_zone=[
            ZoneDwell(zone_id=zone, avg_dwell_ms=round(mean(values), 2))
            for zone, values in sorted(dwell_by_zone.items())
        ],
        queue_depth=queue_depth,
        abandonment_rate=abandonment_rate,
    )


def compute_funnel(store_id: str) -> FunnelResponse:
    rows = _active_rows(fetch_events(store_id))
    sessions = _events_by_session(rows)
    converted = converted_sessions(store_id, rows)

    entry = set()
    zone_visit = set()
    queue = set()
    for session_id, events in sessions.items():
        types = {row["event_type"] for row in events}  # type: ignore[index]
        if "ENTRY" in types or "REENTRY" in types:
            entry.add(session_id)
        if {"ZONE_ENTER", "ZONE_DWELL", "ZONE_EXIT"} & types:
            zone_visit.add(session_id)
        if "BILLING_QUEUE_JOIN" in types:
            queue.add(session_id)

    counts = [len(entry), len(zone_visit), len(queue), len(converted)]
    names = ["ENTRY", "ZONE_VISIT", "BILLING_QUEUE", "PURCHASE"]
    steps: list[FunnelStep] = []
    previous = counts[0] if counts else 0
    for name, count in zip(names, counts):
        dropoff = round((previous - count) / previous, 4) if previous else 0.0
        steps.append(FunnelStep(step=name, count=count, dropoff_pct=max(dropoff, 0.0)))
        previous = count
    return FunnelResponse(store_id=store_id, steps=steps)


def compute_heatmap(store_id: str) -> HeatmapResponse:
    rows = _active_rows(fetch_events(store_id))
    sessions = _events_by_session(rows)
    visits: dict[str, set[str]] = defaultdict(set)
    dwell: dict[str, list[int]] = defaultdict(list)
    for row in rows:
        if not _is_customer(row) or not row["zone_id"]:  # type: ignore[index]
            continue
        zone = row["zone_id"]  # type: ignore[index]
        if row["event_type"] in {"ZONE_ENTER", "ZONE_DWELL"}:  # type: ignore[index]
            visits[zone].add(_session_key(row))
        if row["event_type"] == "ZONE_DWELL":  # type: ignore[index]
            dwell[zone].append(row["dwell_ms"] or 0)  # type: ignore[index]

    max_visit = max((len(value) for value in visits.values()), default=1)
    zones = [
        HeatmapZone(
            zone_id=zone,
            visit_frequency=len(session_ids),
            average_dwell_ms=round(mean(dwell.get(zone, [0])), 2),
            normalized_score=int(round((len(session_ids) / max_visit) * 100)),
        )
        for zone, session_ids in sorted(visits.items())
    ]
    return HeatmapResponse(
        store_id=store_id,
        zones=zones,
        data_confidence="OK" if len(sessions) >= 20 else "LOW",
    )


def compute_anomalies(store_id: str) -> AnomalyResponse:
    all_rows = fetch_events(store_id)
    rows = _active_rows(all_rows)
    metrics = compute_metrics(store_id)
    anomalies: list[Anomaly] = []

    if metrics.queue_depth >= 8:
        anomalies.append(
            Anomaly(
                type="QUEUE_SPIKE",
                severity=Severity.CRITICAL if metrics.queue_depth >= 12 else Severity.WARN,
                message=f"Billing queue depth is {metrics.queue_depth}.",
                suggested_action="Open an additional billing counter or move floor staff to checkout.",
            )
        )

    seven_day_average = None
    if rows:
        current_date = max(_dt(row).date() for row in rows)
        start_date = current_date - timedelta(days=7)
        baseline_rows = [
            row for row in all_rows if start_date <= _dt(row).date() < current_date
        ]
        seven_day_average = _daily_conversion_average(store_id, baseline_rows, current_date)
        if seven_day_average is None:
            seven_day_average = DEFAULT_CONVERSION_BASELINE
    if (
        seven_day_average is not None
        and metrics.unique_visitors >= 5
        and metrics.conversion_rate < seven_day_average * 0.6
    ):
        anomalies.append(
            Anomaly(
                type="CONVERSION_DROP",
                severity=Severity.WARN,
                message="Conversion is materially below the configured 7-day baseline.",
                suggested_action="Review billing friction, staff allocation, and stockouts in high-intent zones.",
            )
        )

    latest = max((_dt(row) for row in rows), default=None)
    if latest:
        recent_cutoff = latest - timedelta(minutes=30)
        visited_recently = {
            row["zone_id"]
            for row in rows
            if _is_customer(row)
            and row["zone_id"]
            and row["event_type"] in {"ZONE_ENTER", "ZONE_DWELL"}  # type: ignore[index]
            and _dt(row) >= recent_cutoff
        }
        ever_visited = {
            row["zone_id"]
            for row in rows
            if _is_customer(row) and row["zone_id"] and row["event_type"] in {"ZONE_ENTER", "ZONE_DWELL"}  # type: ignore[index]
        }
        expected_zones = set(ever_visited)
        try:
            from app.storage import load_store_layout

            store = load_store_layout().get("stores", {}).get(store_id, {})
            expected_zones.update(
                zone
                for zone in store.get("zones", [])
                if zone not in {"ENTRY", "EXIT"} and str(zone).upper() not in BILLING_ZONES
            )
        except Exception:
            pass
        for zone in sorted(expected_zones - visited_recently):
            anomalies.append(
                Anomaly(
                    type="DEAD_ZONE",
                    severity=Severity.INFO,
                    message=f"No visits detected in {zone} for at least 30 minutes.",
                    suggested_action="Check camera coverage and consider staff-driven discovery for the zone.",
                )
            )

    return AnomalyResponse(store_id=store_id, anomalies=anomalies)
