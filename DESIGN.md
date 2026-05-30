# DESIGN

## Architecture Overview

This project is built as a small but production-shaped event intelligence platform. The CCTV side is represented by `pipeline/detect.py`, `pipeline/tracker.py`, and `pipeline/emit.py`. The pipeline emits JSONL events that match the challenge schema and can also post those events directly to the API in batches of at most 500. The API is a FastAPI application in `app/main.py`. It validates and deduplicates events, stores them in SQLite, and computes analytics from the stored event stream.

The storage design is deliberately simple: one append-only `events` table keyed by `event_id`, with indexes on `(store_id, timestamp)` and `(store_id, visitor_id)`. This keeps ingestion idempotent and makes the scoring endpoints easy to reason about. In production I would move this to Postgres for durability and partitioning, and Kafka or Redpanda would sit between detection workers and the API. For the challenge, SQLite keeps `docker compose up` reliable and removes any manual infrastructure step.

Analytics are computed from sessions, not raw event counts. The pipeline assigns `visitor_id` at visit/session level. Staff events are stored, but every metric path excludes `is_staff=true`. Purchase conversion is inferred by correlating POS transactions with billing-zone or billing-queue events in the five minutes before a transaction. Queue depth prefers the latest detector-reported `metadata.queue_depth` and falls back to joins minus abandons. Conversion-drop anomaly detection uses prior seven-day daily conversion history when present, with a documented `CONVERSION_BASELINE` fallback for short challenge datasets. This handles the provided constraint that POS data has no customer identity.

The live dashboard is intentionally thin. It polls the same production endpoints every few seconds instead of reading private process state. For bonus proof, `pipeline/replay.py` replays a JSONL event stream into `/events/ingest` with a configurable delay and batch size. Keeping `/dashboard` open while replay runs shows metrics changing as events land, proving the real connection from generated event stream to ingestion API to metrics output.

## Production Readiness

Every request is logged as a structured JSON line with `trace_id`, `store_id`, endpoint, latency, status code, and event count for ingestion. For ingest requests the store id is inferred from the submitted event batch so operational logs remain useful. The API has a custom database-unavailable exception path that returns HTTP 503 without stack traces. Ingestion validates each event independently so partial success is possible. Duplicate `event_id` values are ignored rather than inserted twice, making client retries safe.

The tests cover empty stores, all-staff exclusion behavior through staff-filtered metrics, zero purchases, re-entry in the funnel, queue-spike anomalies, stale feeds, idempotent ingestion, partial success, and pipeline output. The `pytest.ini` enforces more than 70 percent statement coverage.

## Detection Pipeline

The submitted pipeline has three layers. The primary video mode opens a clip with Ultralytics YOLOv8, tracks person boxes with ByteTrack, derives entry/floor/billing zone events, and preserves detector confidence in the emitted event stream. The default video pass favors recall over speed with a lower person threshold, larger inference size, and every-fifth-frame sampling. The event builder emits `ZONE_ENTER`, repeated 30-second `ZONE_DWELL`, `ZONE_EXIT`, `BILLING_QUEUE_JOIN`, and POS-window-based `BILLING_QUEUE_ABANDON` events, so the output matches the behavioral catalogue more closely than a single aggregate dwell record. It also stores compact HSV appearance signatures in a registry so subsequent camera runs can reuse the same `visitor_id` for overlapping camera views and emit `REENTRY` when a previously exited visitor returns. The second layer uses OpenCV HOG and frame-difference motion tracking when YOLO weights or tracker dependencies are unavailable. The deterministic fallback creates realistic event streams only when the evaluator machine cannot decode a video or no detector produces tracks, which keeps the API and dashboard demonstrable in Docker. This gives the submission a real frame-to-event path while keeping graceful degradation for constrained machines.

## AI-Assisted Decisions

AI influenced three decisions. First, I asked for a practical architecture under hackathon constraints. The suggestion was to use Kafka, Postgres, Redis, and a React dashboard. I rejected that for the base submission because it would increase setup risk. I kept the event-driven shape but chose FastAPI plus SQLite, which is easier to run and still demonstrates idempotent ingest and session analytics.

Second, AI suggested using a heavy multi-camera re-identification stack with OSNet and vector search. I accepted the conceptual idea that visitor identity should be session-scoped and camera-aware, but rejected shipping a heavyweight dependency without labeled calibration data. The code stores `visitor_id`, `camera_id`, confidence, and metadata so a re-ID model can be introduced later.

Third, AI suggested anomaly detection with statistical baselines. I accepted that direction for conversion drop and compute it against prior event sessions in the previous seven days when history exists. Queue spikes and dead zones are rule-based because the challenge values explainable operational alerts, and store managers need suggested actions rather than opaque scores.
