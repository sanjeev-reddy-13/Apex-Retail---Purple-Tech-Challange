# PROMPT: Verify production-readiness behavior: structured logs, graceful DB failures, and all-staff metrics.
# CHANGES MADE: Added targeted FastAPI tests for operational rubric items rather than broad happy paths.

from __future__ import annotations

import json
import logging

from app.storage import StorageUnavailable
from pipeline.emit import synthetic_events


def test_ingest_structured_log_includes_required_fields(client, caplog):
    caplog.set_level(logging.INFO, logger="store_intelligence")
    events = synthetic_events(visitors=1)[:1]
    response = client.post("/events/ingest", json={"events": events})
    assert response.status_code == 200

    record = json.loads(caplog.records[-1].message)
    assert record["trace_id"]
    assert record["store_id"] == "ST1008"
    assert record["endpoint"] == "/events/ingest"
    assert record["event_count"] == 1
    assert record["status_code"] == 200
    assert isinstance(record["latency_ms"], float)


def test_store_endpoint_log_includes_path_store_id(client, caplog):
    caplog.set_level(logging.INFO, logger="store_intelligence")
    response = client.get("/stores/ST1008/metrics")
    assert response.status_code == 200

    record = json.loads(caplog.records[-1].message)
    assert record["store_id"] == "ST1008"
    assert record["endpoint"] == "/stores/ST1008/metrics"
    assert record["status_code"] == 200


def test_database_unavailable_returns_structured_503(client, monkeypatch):
    import app.main as main

    def fail(_: str):
        raise StorageUnavailable("database unavailable")

    monkeypatch.setattr(main, "compute_metrics", fail)
    response = client.get("/stores/ST1008/metrics")
    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable", "code": "DB_UNAVAILABLE"}


def test_all_staff_clip_returns_zero_customer_metrics(client):
    events = synthetic_events(visitors=3)
    for item in events:
        item["is_staff"] = True
    response = client.post("/events/ingest", json={"events": events})
    assert response.status_code == 200

    metrics = client.get("/stores/ST1008/metrics").json()
    assert metrics["unique_visitors"] == 0
    assert metrics["conversion_rate"] == 0.0
    assert metrics["average_dwell_per_zone"] == []
