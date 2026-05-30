# PROMPT: Cover heatmap confidence, anomaly rules, and health stale-feed handling.
# CHANGES MADE: Used generated events and asserted public endpoint behavior without relying on raw footage.

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pipeline.emit import event, synthetic_events


def test_heatmap_reports_low_confidence_for_small_samples(client):
    client.post("/events/ingest", json={"events": synthetic_events(visitors=4)})
    heatmap = client.get("/stores/STORE_BLR_002/heatmap").json()
    assert heatmap["data_confidence"] == "LOW"
    assert all(0 <= zone["normalized_score"] <= 100 for zone in heatmap["zones"])


def test_anomalies_detect_queue_spike(client):
    now = datetime.now(timezone.utc)
    events = [
        event(
            store_id="STORE_SPIKE",
            camera_id="CAM_BILLING_01",
            visitor_id=f"VIS_Q_{idx}",
            event_type="BILLING_QUEUE_JOIN",
            timestamp=now + timedelta(seconds=idx),
            zone_id="BILLING",
        )
        for idx in range(9)
    ]
    client.post("/events/ingest", json={"events": events})
    anomalies = client.get("/stores/STORE_SPIKE/anomalies").json()["anomalies"]
    assert any(item["type"] == "QUEUE_SPIKE" for item in anomalies)


def test_anomalies_detect_conversion_drop_with_fallback_baseline(client):
    now = datetime(2026, 3, 3, 16, 0, tzinfo=timezone.utc)
    events = [
        event(
            store_id="STORE_DROP",
            camera_id="CAM_ENTRY_01",
            visitor_id=f"VIS_DROP_{idx}",
            event_type="ENTRY",
            timestamp=now + timedelta(seconds=idx),
        )
        for idx in range(6)
    ]
    client.post("/events/ingest", json={"events": events})
    anomalies = client.get("/stores/STORE_DROP/anomalies").json()["anomalies"]
    assert any(item["type"] == "CONVERSION_DROP" for item in anomalies)


def test_health_reports_stale_feed(client):
    old = datetime.now(timezone.utc) - timedelta(minutes=20)
    client.post(
        "/events/ingest",
        json={
            "events": [
                event(
                    store_id="STORE_STALE",
                    camera_id="CAM_ENTRY_01",
                    visitor_id="VIS_OLD",
                    event_type="ENTRY",
                    timestamp=old,
                )
            ]
        },
    )
    health = client.get("/health").json()
    assert health["status"] == "degraded"
    assert "STALE_FEED:STORE_STALE" in health["warnings"]
