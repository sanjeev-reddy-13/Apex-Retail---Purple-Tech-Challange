# Apex Store Intelligence

AI-powered store intelligence system for the Purplle Tech Challenge 2026 Round 2. It converts CCTV clips into structured visitor events, ingests them through a production-style API, computes live retail metrics, detects anomalies, and exposes a live dashboard.

## Setup in 5 Commands

```bash
git clone <your-repo-url>
cd store-intelligence
docker compose up --build
python -m pipeline.run_all --input-dir "Store 1" --input-dir "Store 2" --output data/all_cctv_events.jsonl --api-url http://localhost:8000
curl http://localhost:8000/stores/ST1008/metrics
```

The API runs at `http://localhost:8000`. The live web dashboard is available at `http://localhost:8000/dashboard`.

Production-readiness checks are covered by tests: structured request logs include `trace_id`, `store_id`, endpoint, latency, ingest event count, and status code; duplicate event ingestion is idempotent; database failures return structured HTTP 503 responses; and edge cases include empty stores, all-staff clips, zero purchases, and re-entry in the funnel.

## What Is Included

- `POST /events/ingest` accepts up to 500 events, validates each item, deduplicates by `event_id`, supports partial success, and is idempotent.
- `GET /stores/{id}/metrics` returns unique visitors, conversion rate, dwell by zone, queue depth, and abandonment rate.
- `GET /stores/{id}/funnel` computes `Entry -> Zone Visit -> Billing Queue -> Purchase` at session level.
- `GET /stores/{id}/heatmap` returns zone frequency, dwell, normalized heat scores, and low-confidence flags for small samples.
- `GET /stores/{id}/anomalies` reports queue spikes, conversion drops, and dead zones with suggested action.
- `GET /health` returns last event timestamp per store and `STALE_FEED` warnings after 10 minutes.

## Running Detection on Clips

Do not upload CCTV files to GitHub. For local evaluation, this workspace expects the extracted folders `Store 1` and `Store 2` beside the source code, or you can pass absolute paths from Downloads.

```powershell
python -m pipeline.detect --input "Store 1\CAM 3 - entry.mp4" --store-id ST1008 --camera-id ST1008_ENTRY_01 --output data/events.jsonl --api-url http://localhost:8000 --model yolov8n.pt --tracker bytetrack.yaml --conf 0.15 --imgsz 960 --frame-step 5 --registry data/ST1008_visitor_registry.json
```

To process both stores across all available angles, use the combined runner. It creates one per-store appearance registry so overlapping cameras and re-entry have a chance to reuse the same visitor token without mixing identities across stores:

```powershell
python -m pipeline.run_all --input-dir "Store 1" --input-dir "Store 2" --output data/all_cctv_events.jsonl --api-url http://localhost:8000 --model yolov8n.pt --tracker bytetrack.yaml --conf 0.15 --imgsz 960 --frame-step 5 --registry-dir data
```

Default camera mapping for the current resource folders:

```text
Store 1/CAM 1 - zone.mp4 -> ST1008_ZONE_01 (zone)
Store 1/CAM 2 - zone.mp4 -> ST1008_ZONE_02 (zone)
Store 1/CAM 3 - entry.mp4 -> ST1008_ENTRY_01 (entry)
Store 1/CAM 5 - billing.mp4 -> ST1008_BILLING_01 (billing)
Store 2/entry 1.mp4 -> ST2001_ENTRY_01 (entry)
Store 2/entry 2.mp4 -> ST2001_ENTRY_02 (entry)
Store 2/zone.mp4 -> ST2001_ZONE_01 (zone)
Store 2/billing_area.mp4 -> ST2001_BILLING_01 (billing)
```

On Linux/macOS:

```bash
API_URL=http://localhost:8000 STORE_ID=ST1008 ./pipeline/run.sh "/path/to/CAM 1 - zone.mp4"
```

The current pipeline uses YOLOv8 + ByteTrack as the primary video path. When a video is provided, `pipeline/detect.py` runs Ultralytics YOLO person detection with `bytetrack.yaml`, classifies entry/floor/billing zones, flags likely staff with a lightweight uniform heuristic, and emits schema-valid events with confidence values. It also writes an appearance registry through `--registry`; run entry, floor, and billing clips with the same registry path to deduplicate overlapping cameras and emit `REENTRY` when a previously exited visitor returns. The default video settings now favor detection quality: lower person confidence threshold, `960px` inference, and every fifth frame. The event timestamps are scaled to the challenge's 20-minute clip window when local video files are shorter, which keeps the billing events comparable with POS transaction timestamps. The event builder emits repeated 30-second dwell events, zone exits, and billing abandon events when no POS transaction appears within the required five-minute window. If the evaluator machine cannot load YOLO weights, it falls back to OpenCV HOG and frame-difference motion tracking so the API and dashboard still remain runnable. Use `--frame-step 1` for the highest-fidelity pass, or a larger value for quick smoke checks.

## Local Development

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pytest
uvicorn app.main:app --reload
```

The SQLite database defaults to `data/store_intelligence.db`. Override paths with:

- `STORE_INTEL_DB`
- `POS_CSV_PATH`
- `STORE_LAYOUT_PATH`
- `CONVERSION_BASELINE`

## API Example

```bash
python -m pipeline.run_all --input-dir "Store 1" --input-dir "Store 2" --output data/all_cctv_events.jsonl
python -m pipeline.run_all --input-dir "Store 1" --input-dir "Store 2" --output data/all_cctv_events.jsonl --api-url http://localhost:8000
curl http://localhost:8000/stores/ST1008/funnel
```

## Dashboard

Web dashboard:

```text
http://localhost:8000/dashboard
```

<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/8f0b5636-d5f9-4a49-8f65-08311d6d891c" />

<img width="1920" height="1080" alt="image" src="https://github.com/user-attachments/assets/64bce467-f96b-4062-acb8-9ed235e7c88b" />


Terminal dashboard:

```bash
python dashboard.py
```

Both update while events are ingested, proving the path from event stream to API analytics.

Bonus Part E simulated real-time proof:

```powershell
python -m pipeline.detect --input "Store 1\CAM 3 - entry.mp4" --store-id ST1008 --camera-id ST1008_ENTRY_01 --output data/events.jsonl --model yolov8n.pt --tracker bytetrack.yaml --conf 0.15 --imgsz 960 --frame-step 5
python -m pipeline.replay data/events.jsonl --api-url http://localhost:8000 --delay 1 --batch-size 1
```

Keep `http://localhost:8000/dashboard` open while `pipeline.replay` runs; the visitor count, queue depth, conversion rate, and dwell table update as each event batch lands. This proves the detection output, ingest API, analytics layer, and dashboard are connected rather than only batch-processed.


## Repository Safety

`.gitignore` excludes ZIP files, video formats, and raw footage folders. The repository includes only small CSV/JSON fixtures needed for tests and demo runs. Do not upload the challenge videos or extracted raw footage to GitHub.
