# PROMPT: Build tests proving idempotent event ingestion, partial success, and schema validation.
# CHANGES MADE: Added focused FastAPI client tests using isolated SQLite databases per test.

from __future__ import annotations

from pipeline.emit import synthetic_events


def test_ingest_is_idempotent_and_supports_partial_success(client):
    events = synthetic_events(visitors=2)[:3]
    bad = dict(events[0])
    bad["event_id"] = "bad-event"
    bad["confidence"] = 2.0

    response = client.post("/events/ingest", json={"events": events + [events[0], bad]})
    assert response.status_code == 207
    body = response.json()
    assert body["accepted"] == 3
    assert body["duplicates"] == 1
    assert body["rejected"] == 1
    assert body["errors"][0]["index"] == 4

    response = client.post("/events/ingest", json={"events": events})
    assert response.status_code == 200
    assert response.json()["duplicates"] == 3


def test_ingest_rejects_oversized_batch(client):
    event = synthetic_events(visitors=1)[0]
    response = client.post("/events/ingest", json={"events": [event] * 501})
    assert response.status_code == 207
    assert response.json()["rejected"] == 1


def test_ingest_rejects_non_object_body(client):
    response = client.post("/events/ingest", json=[])
    assert response.status_code == 207
    body = response.json()
    assert body["accepted"] == 0
    assert body["errors"][0]["error"] == "request body must be an object with an events list"
