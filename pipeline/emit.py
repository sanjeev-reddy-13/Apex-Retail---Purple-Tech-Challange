from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable
from urllib import request


def event(
    *,
    store_id: str,
    camera_id: str,
    visitor_id: str,
    event_type: str,
    timestamp: datetime,
    zone_id: str | None = None,
    dwell_ms: int | None = None,
    is_staff: bool = False,
    confidence: float = 0.86,
    metadata: dict | None = None,
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "store_id": store_id,
        "camera_id": camera_id,
        "visitor_id": visitor_id,
        "event_type": event_type,
        "timestamp": timestamp.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "zone_id": zone_id,
        "dwell_ms": dwell_ms,
        "is_staff": is_staff,
        "confidence": round(confidence, 3),
        "metadata": metadata or {},
    }


def write_jsonl(events: Iterable[dict], output: Path) -> int:
    output.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output.open("w", encoding="utf-8") as handle:
        for item in events:
            handle.write(json.dumps(item, sort_keys=True) + "\n")
            count += 1
    return count


def read_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def post_events(events: list[dict], api_url: str, batch_size: int = 500) -> list[dict]:
    responses: list[dict] = []
    for start in range(0, len(events), batch_size):
        batch = events[start : start + batch_size]
        body = json.dumps({"events": batch}).encode("utf-8")
        req = request.Request(
            f"{api_url.rstrip('/')}/events/ingest",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with request.urlopen(req, timeout=15) as response:
            responses.append(json.loads(response.read().decode("utf-8")))
    return responses


def replay_events(
    events: list[dict],
    api_url: str,
    *,
    delay_seconds: float = 1.0,
    batch_size: int = 1,
) -> list[dict]:
    responses: list[dict] = []
    for start in range(0, len(events), batch_size):
        responses.extend(post_events(events[start : start + batch_size], api_url, batch_size=batch_size))
        if delay_seconds > 0 and start + batch_size < len(events):
            time.sleep(delay_seconds)
    return responses


def synthetic_events(store_id: str = "STORE_BLR_002", visitors: int = 24) -> list[dict]:
    base = datetime(2026, 3, 3, 14, 0, tzinfo=timezone.utc)
    zones = ["SKINCARE", "MAKEUP", "HAIRCARE", "BILLING"]
    events: list[dict] = []
    for idx in range(visitors):
        visitor_id = f"VIS_{idx:04d}"
        is_staff = idx in {2, 17}
        start = base + timedelta(minutes=idx)
        camera = "CAM_ENTRY_01"
        events.append(
            event(
                store_id=store_id,
                camera_id=camera,
                visitor_id=visitor_id,
                event_type="ENTRY" if idx != 7 else "REENTRY",
                timestamp=start,
                is_staff=is_staff,
                confidence=0.92,
                metadata={"session_seq": 1, "source": "synthetic"},
            )
        )
        for zone_index, zone in enumerate(zones[: 2 + (idx % 3)]):
            entered = start + timedelta(minutes=zone_index + 1)
            events.append(
                event(
                    store_id=store_id,
                    camera_id="CAM_FLOOR_01",
                    visitor_id=visitor_id,
                    event_type="ZONE_ENTER",
                    timestamp=entered,
                    zone_id=zone,
                    is_staff=is_staff,
                    metadata={"session_seq": zone_index + 2},
                )
            )
            events.append(
                event(
                    store_id=store_id,
                    camera_id="CAM_FLOOR_01",
                    visitor_id=visitor_id,
                    event_type="ZONE_DWELL",
                    timestamp=entered + timedelta(seconds=15),
                    zone_id=zone,
                    dwell_ms=5000 + (idx % 5) * 2200,
                    is_staff=is_staff,
                    metadata={"sku_zone": zone, "session_seq": zone_index + 3},
                )
            )
        if idx % 3 != 1 and not is_staff:
            join_time = start + timedelta(minutes=8)
            events.append(
                event(
                    store_id=store_id,
                    camera_id="CAM_BILLING_01",
                    visitor_id=visitor_id,
                    event_type="BILLING_QUEUE_JOIN",
                    timestamp=join_time,
                    zone_id="BILLING",
                    metadata={"queue_depth": (idx % 9) + 1, "session_seq": 8},
                )
            )
            if idx % 10 == 0:
                events.append(
                    event(
                        store_id=store_id,
                        camera_id="CAM_BILLING_01",
                        visitor_id=visitor_id,
                        event_type="BILLING_QUEUE_ABANDON",
                        timestamp=join_time + timedelta(minutes=3),
                        zone_id="BILLING",
                        metadata={"queue_depth": (idx % 9), "session_seq": 9},
                    )
                )
        events.append(
            event(
                store_id=store_id,
                camera_id=camera,
                visitor_id=visitor_id,
                event_type="EXIT",
                timestamp=start + timedelta(minutes=13),
                is_staff=is_staff,
                metadata={"session_seq": 10},
            )
        )
    return events
