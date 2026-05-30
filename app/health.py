from __future__ import annotations

from datetime import timedelta

from app.models import HealthResponse
from app.storage import fetch_all_store_last_seen, utc_now


def service_health() -> HealthResponse:
    stores = fetch_all_store_last_seen()
    warnings: list[str] = []
    now = utc_now()
    for store_id, last_seen in stores.items():
        if last_seen and now - last_seen > timedelta(minutes=10):
            warnings.append(f"STALE_FEED:{store_id}")
    return HealthResponse(status="degraded" if warnings else "ok", stores=stores, warnings=warnings)

