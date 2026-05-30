from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse

from app.analytics import compute_anomalies, compute_funnel, compute_heatmap, compute_metrics
from app.health import service_health
from app.ingestion import event_count, ingest_batch
from app.logging_config import request_logger
from app.storage import StorageUnavailable, init_db


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Apex Store Intelligence", version="1.0.0", lifespan=lifespan)
app.middleware("http")(request_logger)


def _store_id_from_payload(payload: object) -> str | None:
    if not isinstance(payload, dict):
        return None
    events = payload.get("events")
    if not isinstance(events, list):
        return None
    store_ids = sorted(
        {
            event.get("store_id")
            for event in events
            if isinstance(event, dict) and isinstance(event.get("store_id"), str)
        }
    )
    if not store_ids:
        return None
    return store_ids[0] if len(store_ids) == 1 else ",".join(store_ids[:3])


@app.exception_handler(StorageUnavailable)
async def storage_exception_handler(_: Request, exc: StorageUnavailable) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": str(exc), "code": "DB_UNAVAILABLE"})


@app.exception_handler(Exception)
async def general_exception_handler(_: Request, exc: Exception) -> JSONResponse:
    if isinstance(exc, HTTPException):
        raise exc
    return JSONResponse(status_code=500, content={"detail": "internal server error", "code": "INTERNAL_ERROR"})


@app.post("/events/ingest")
async def ingest_events(request: Request) -> JSONResponse:
    try:
        payload = await request.json()
    except Exception:
        request.state.event_count = 0
        return JSONResponse(
            status_code=400,
            content={
                "accepted": 0,
                "duplicates": 0,
                "rejected": 1,
                "errors": [{"index": -1, "event_id": None, "error": "invalid JSON body"}],
            },
        )
    request.state.event_count = event_count(payload)
    request.state.store_id = _store_id_from_payload(payload)
    response = ingest_batch(payload)
    status = 207 if response.rejected else 200
    return JSONResponse(status_code=status, content=response.model_dump(mode="json"))


@app.get("/stores/{id}/metrics")
def store_metrics(id: str):
    return compute_metrics(id)


@app.get("/stores/{id}/funnel")
def store_funnel(id: str):
    return compute_funnel(id)


@app.get("/stores/{id}/heatmap")
def store_heatmap(id: str):
    return compute_heatmap(id)


@app.get("/stores/{id}/anomalies")
def store_anomalies(id: str):
    return compute_anomalies(id)


@app.get("/health")
def health():
    return service_health()


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard() -> str:
    return """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Apex Store Intelligence</title>
  <style>
    :root { color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, Arial; }
    body { margin: 0; background: #f6f7f9; color: #18202a; }
    header { padding: 18px 24px; background: #111827; color: white; display:flex; justify-content:space-between; align-items:center; }
    main { padding: 24px; display: grid; gap: 18px; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); }
    section { background: white; border: 1px solid #dce1e8; border-radius: 8px; padding: 18px; min-height: 110px; }
    h1 { font-size: 20px; margin: 0; }
    h2 { font-size: 13px; text-transform: uppercase; color: #5e6a78; margin: 0 0 10px; }
    .value { font-size: 34px; font-weight: 750; }
    .muted { color: #6b7280; font-size: 14px; }
    table { width: 100%; border-collapse: collapse; }
    td { padding: 8px 0; border-top: 1px solid #edf0f4; }
    input, button { padding: 9px 11px; border-radius: 6px; border: 1px solid #cbd5e1; }
    button { background: #2563eb; color: white; border-color: #2563eb; cursor: pointer; }
  </style>
</head>
<body>
  <header>
    <h1>Apex Store Intelligence</h1>
    <div>
      <input id="store" value="STORE_BLR_002" aria-label="store id">
      <button onclick="refresh()">Refresh</button>
    </div>
  </header>
  <main>
    <section><h2>Unique visitors</h2><div class="value" id="visitors">0</div></section>
    <section><h2>Conversion rate</h2><div class="value" id="conversion">0%</div></section>
    <section><h2>Queue depth</h2><div class="value" id="queue">0</div></section>
    <section><h2>Abandonment</h2><div class="value" id="abandonment">0%</div></section>
    <section style="grid-column: 1 / -1;"><h2>Zone dwell</h2><table id="zones"></table></section>
    <section style="grid-column: 1 / -1;"><h2>Anomalies</h2><div id="anomalies" class="muted"></div></section>
  </main>
  <script>
    async function refresh() {
      const store = document.getElementById('store').value;
      const metrics = await fetch(`/stores/${store}/metrics`).then(r => r.json());
      const anomalies = await fetch(`/stores/${store}/anomalies`).then(r => r.json());
      document.getElementById('visitors').textContent = metrics.unique_visitors;
      document.getElementById('conversion').textContent = Math.round(metrics.conversion_rate * 100) + '%';
      document.getElementById('queue').textContent = metrics.queue_depth;
      document.getElementById('abandonment').textContent = Math.round(metrics.abandonment_rate * 100) + '%';
      document.getElementById('zones').innerHTML = metrics.average_dwell_per_zone
        .map(z => `<tr><td>${z.zone_id}</td><td>${Math.round(z.avg_dwell_ms / 1000)}s</td></tr>`).join('');
      document.getElementById('anomalies').innerHTML = anomalies.anomalies.length
        ? anomalies.anomalies.map(a => `<p><strong>${a.severity}</strong> ${a.type}: ${a.suggested_action}</p>`).join('')
        : 'No active anomalies';
    }
    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>
"""
