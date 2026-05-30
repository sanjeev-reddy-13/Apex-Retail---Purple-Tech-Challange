# Apex Store Intelligence

AI-powered store intelligence system for the Purplle Tech Challenge 2026 Round 2. It converts CCTV clips into structured visitor events, ingests them through a production-style API, computes live retail metrics, detects anomalies, and exposes a live dashboard.

## Setup in 5 Commands

```bash
git clone <your-repo-url>
cd store-intelligence
docker compose up --build
python -m pipeline.detect --output data/events.jsonl --api-url http://localhost:8000
curl http://localhost:8000/stores/STORE_BLR_002/metrics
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

Do not copy CCTV files into the repository. Keep them in Downloads or another local folder and pass the clip path:

```powershell
python -m pipeline.detect --input "C:\Users\sanje\Downloads\CCTV Footage\CAM 1.mp4" --store-id STORE_BLR_002 --camera-id CAM_ENTRY_01 --output data/events.jsonl --api-url http://localhost:8000 --model yolov8n.pt --tracker bytetrack.yaml --conf 0.15 --imgsz 960 --frame-step 5 --registry data/visitor_registry.json
```

On Linux/macOS:

```bash
API_URL=http://localhost:8000 STORE_ID=STORE_BLR_002 ./pipeline/run.sh "/path/to/CAM 1.mp4"
```

The current pipeline uses YOLOv8 + ByteTrack as the primary video path. When a video is provided, `pipeline/detect.py` runs Ultralytics YOLO person detection with `bytetrack.yaml`, classifies entry/floor/billing zones, flags likely staff with a lightweight uniform heuristic, and emits schema-valid events with confidence values. It also writes an appearance registry through `--registry`; run entry, floor, and billing clips with the same registry path to deduplicate overlapping cameras and emit `REENTRY` when a previously exited visitor returns. The default video settings now favor detection quality: lower person confidence threshold, `960px` inference, and every fifth frame. The event builder emits repeated 30-second dwell events, zone exits, and billing abandon events when no POS transaction appears within the required five-minute window. If the evaluator machine cannot load YOLO weights, it falls back to OpenCV HOG and frame-difference motion tracking so the API and dashboard still remain runnable. Use `--frame-step 1` for the highest-fidelity pass, or a larger value for quick smoke checks.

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
python -m pipeline.detect --output data/events.jsonl
python -m pipeline.detect --output data/events.jsonl --api-url http://localhost:8000
curl http://localhost:8000/stores/STORE_BLR_002/funnel
```

## Dashboard

Web dashboard:

```text
http://localhost:8000/dashboard
```

Terminal dashboard:

```bash
python dashboard.py
```

Both update while events are ingested, proving the path from event stream to API analytics.

Bonus Part E simulated real-time proof:

```powershell
python -m pipeline.detect --input "C:\Users\sanje\Downloads\CCTV Footage\CAM 1.mp4" --store-id STORE_BLR_002 --camera-id CAM_ENTRY_01 --output data/events.jsonl --model yolov8n.pt --tracker bytetrack.yaml --conf 0.15 --imgsz 960 --frame-step 5
python -m pipeline.replay data/events.jsonl --api-url http://localhost:8000 --delay 1 --batch-size 1
```

Keep `http://localhost:8000/dashboard` open while `pipeline.replay` runs; the visitor count, queue depth, conversion rate, and dwell table update as each event batch lands. This proves the detection output, ingest API, analytics layer, and dashboard are connected rather than only batch-processed.

## Repository Safety

`.gitignore` excludes ZIP files, video formats, and raw footage folders. The repository includes only small CSV/JSON fixtures needed for tests and demo runs. Do not upload the challenge videos or extracted raw footage to GitHub.
