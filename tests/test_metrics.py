# PROMPT: Verify analytics edge cases: staff exclusion, re-entry, zero purchases, and billing conversion inference.
# CHANGES MADE: Seeded synthetic events through the public API and asserted session-level outputs.

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pipeline.emit import event
from pipeline.emit import synthetic_events


def test_metrics_exclude_staff_and_calculate_conversion(client):
    events = synthetic_events(visitors=12)
    response = client.post("/events/ingest", json={"events": events})
    assert response.status_code == 200

    metrics = client.get("/stores/STORE_BLR_002/metrics").json()
    assert metrics["date"] == "2026-03-03"
    assert metrics["unique_visitors"] == 11
    assert metrics["purchases"] == 6
    assert metrics["converted_visitors"] >= 1
    assert 0 < metrics["conversion_rate"] <= 1
    assert metrics["average_dwell_per_zone"]


def test_funnel_counts_reentry_as_session_not_extra_visit(client):
    events = synthetic_events(visitors=9)
    client.post("/events/ingest", json={"events": events})

    funnel = client.get("/stores/STORE_BLR_002/funnel").json()
    steps = {step["step"]: step for step in funnel["steps"]}
    assert steps["ENTRY"]["count"] == 8
    assert steps["ZONE_VISIT"]["count"] == 8
    assert steps["BILLING_QUEUE"]["count"] < steps["ENTRY"]["count"]


def test_empty_store_and_zero_purchases_are_safe(client):
    response = client.get("/stores/STORE_NO_DATA/metrics")
    assert response.status_code == 200
    body = response.json()
    assert body["unique_visitors"] == 0
    assert body["conversion_rate"] == 0.0
    assert body["abandonment_rate"] == 0.0


def test_metrics_uses_reported_live_queue_depth(client):
    now = datetime(2026, 3, 3, 15, 0, tzinfo=timezone.utc)
    events = [
        event(
            store_id="STORE_QUEUE",
            camera_id="CAM_BILLING_01",
            visitor_id=f"VIS_Q_{idx}",
            event_type="BILLING_QUEUE_JOIN",
            timestamp=now + timedelta(seconds=idx),
            zone_id="BILLING",
            metadata={"queue_depth": idx + 2},
        )
        for idx in range(3)
    ]
    client.post("/events/ingest", json={"events": events})
    metrics = client.get("/stores/STORE_QUEUE/metrics").json()
    assert metrics["queue_depth"] == 4
