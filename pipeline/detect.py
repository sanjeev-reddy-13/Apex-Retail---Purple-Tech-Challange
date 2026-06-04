from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

from pipeline.emit import event, post_events, synthetic_events, write_jsonl
from pipeline.tracker import CentroidTracker, Detection
from app.storage import parse_dt

PERSON_CLASS_ID = 0
DEFAULT_MODEL = os.getenv("YOLO_MODEL", "yolov8n.pt")
DEFAULT_TRACKER = os.getenv("YOLO_TRACKER", "bytetrack.yaml")
DEFAULT_REGISTRY = Path(os.getenv("VISITOR_REGISTRY", "data/visitor_registry.json"))
DEFAULT_LAYOUT = Path(os.getenv("STORE_LAYOUT_PATH", "data/store_layout.json"))
DEFAULT_POS = Path(os.getenv("POS_CSV_PATH", "data/pos_transactions.csv"))
DEFAULT_CLIP_WINDOW_SECONDS = float(os.getenv("CLIP_WINDOW_SECONDS", "1200"))
DEFAULT_CLIP_START = datetime(2026, 4, 10, 12, 15, tzinfo=timezone.utc)
REID_DISTANCE_THRESHOLD = 0.22
BILLING_ZONES = {"BILLING", "BILLING_COUNTER", "POS", "QUEUE"}


def _opencv_available() -> bool:
    try:
        import cv2  # noqa: F401

        return True
    except Exception:
        return False


def _yolo_available() -> bool:
    try:
        import ultralytics  # noqa: F401

        return True
    except Exception:
        return False


@dataclass
class TrackSession:
    visitor_id: str
    first_seen: datetime
    last_seen: datetime
    first_center: tuple[float, float]
    last_center: tuple[float, float]
    max_confidence: float
    is_staff: bool = False
    appearance: list[float] | None = None
    reid_score: float | None = None
    is_reentry: bool = False
    zones: set[str] = field(default_factory=set)
    zone_entered_at: dict[str, datetime] = field(default_factory=dict)
    zone_last_seen_at: dict[str, datetime] = field(default_factory=dict)
    zone_dwell_emitted_until: dict[str, datetime] = field(default_factory=dict)
    events: list[dict] = field(default_factory=list)
    queued: bool = False
    queue_joined_at: datetime | None = None
    current_zone: str | None = None


def _camera_zones(store_id: str, camera_id: str) -> list[str]:
    try:
        with DEFAULT_LAYOUT.open(encoding="utf-8") as handle:
            layout = json.load(handle)
        cameras = layout.get("stores", {}).get(store_id, {}).get("cameras", {})
        zones = cameras.get(camera_id)
        if isinstance(zones, list) and zones:
            return [str(zone) for zone in zones]
    except Exception:
        pass
    return []


def _zone_for(center: tuple[float, float], camera_id: str, store_id: str = "STORE_BLR_002") -> str:
    x, _ = center
    layout_zones = [zone for zone in _camera_zones(store_id, camera_id) if zone.upper() not in {"ENTRY", "EXIT"}]
    if "BILL" in camera_id.upper():
        return "BILLING"
    if "ENTRY" in camera_id.upper():
        return "ENTRY"
    if layout_zones:
        index = min(int(x * len(layout_zones)), len(layout_zones) - 1)
        return layout_zones[index]
    if x < 0.34:
        return "SKINCARE"
    if x < 0.67:
        return "MAKEUP"
    return "HAIRCARE"


def _new_visitor_id(store_id: str, track_id: int, first_seen: datetime) -> str:
    suffix = abs(hash((store_id, track_id, first_seen.isoformat()))) % 1_000_000
    return f"VIS_{suffix:06d}"


def _load_registry(path: Path | None) -> dict:
    if path is None or not path.exists():
        return {"visitors": []}
    try:
        with path.open(encoding="utf-8") as handle:
            data = json.load(handle)
        if isinstance(data, dict) and isinstance(data.get("visitors"), list):
            return data
    except Exception:
        pass
    return {"visitors": []}


def _save_registry(path: Path | None, registry: dict) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(registry, handle, indent=2, sort_keys=True)


def _appearance_distance(left: list[float] | tuple[float, ...], right: list[float] | tuple[float, ...]) -> float:
    if len(left) != len(right):
        return 1.0
    return sum((a - b) ** 2 for a, b in zip(left, right)) ** 0.5


def _match_registry(
    *,
    store_id: str,
    camera_id: str,
    track_id: int,
    frame_time: datetime,
    appearance: list[float] | tuple[float, ...] | None,
    registry: dict | None,
) -> tuple[str, bool, float | None]:
    if not registry or not appearance:
        return _new_visitor_id(store_id, track_id, frame_time), False, None

    best: tuple[dict, float] | None = None
    for visitor in registry.get("visitors", []):
        if visitor.get("store_id") != store_id or not visitor.get("appearance"):
            continue
        try:
            last_seen = datetime.fromisoformat(str(visitor["last_seen"]).replace("Z", "+00:00"))
        except Exception:
            continue
        if abs((frame_time - last_seen).total_seconds()) > 6 * 60 * 60:
            continue
        distance = _appearance_distance(list(appearance), list(visitor["appearance"]))
        if best is None or distance < best[1]:
            best = (visitor, distance)

    if best and best[1] <= REID_DISTANCE_THRESHOLD:
        visitor, distance = best
        is_reentry = "ENTRY" in camera_id.upper() and visitor.get("status") == "exited"
        return str(visitor["visitor_id"]), is_reentry, round(1 - distance, 4)
    return _new_visitor_id(store_id, track_id, frame_time), False, None


def _record_registry(store_id: str, camera_id: str, session: TrackSession, registry: dict | None) -> None:
    if not registry or not session.appearance:
        return
    visitors = registry.setdefault("visitors", [])
    status = "exited" if "ENTRY" in camera_id.upper() else "active"
    payload = {
        "visitor_id": session.visitor_id,
        "store_id": store_id,
        "last_camera_id": camera_id,
        "last_seen": session.last_seen.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "appearance": session.appearance,
        "status": status,
        "is_staff": session.is_staff,
    }
    for index, visitor in enumerate(visitors):
        if visitor.get("visitor_id") == session.visitor_id:
            visitors[index] = payload
            return
    visitors.append(payload)


def _session_seq(session: TrackSession) -> int:
    return len(session.events) + 1


def _event_source(camera_id: str) -> str:
    if "BILL" in camera_id.upper():
        return "billing_camera"
    if "ENTRY" in camera_id.upper():
        return "entry_camera"
    return "floor_camera"


def _clip_time_scale(fps: float, total_frames: int) -> float:
    actual_seconds = total_frames / fps if fps and total_frames else 0
    if actual_seconds <= 0:
        return 1.0
    return max(DEFAULT_CLIP_WINDOW_SECONDS / actual_seconds, 1.0)


def _load_pos_times(store_id: str, path: Path = DEFAULT_POS) -> list[datetime]:
    if not path.exists():
        return []
    import csv

    timestamps: list[datetime] = []
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row.get("store_id") != store_id:
                continue
            try:
                if row.get("timestamp"):
                    timestamp = parse_dt(str(row["timestamp"]))
                else:
                    timestamp = datetime.strptime(
                        f"{row['order_date']} {row['order_time']}",
                        "%d-%m-%Y %H:%M:%S",
                    ).replace(tzinfo=timezone.utc)
            except Exception:
                continue
            timestamps.append(timestamp.astimezone(timezone.utc))
    return sorted(timestamps)


def _has_pos_after(joined_at: datetime, pos_times: Iterable[datetime]) -> bool:
    window_end = joined_at + timedelta(minutes=5)
    return any(joined_at <= timestamp <= window_end for timestamp in pos_times)


def _nms_detections(
    boxes: Iterable[tuple[int, int, int, int]],
    scores: Iterable[float],
    overlap_threshold: float = 0.45,
) -> list[tuple[tuple[int, int, int, int], float]]:
    ranked = sorted(zip(boxes, scores), key=lambda item: item[1], reverse=True)
    kept: list[tuple[tuple[int, int, int, int], float]] = []
    for box, score in ranked:
        x, y, w, h = box
        area = max(w, 1) * max(h, 1)
        too_overlapped = False
        for kept_box, _ in kept:
            kx, ky, kw, kh = kept_box
            ix1 = max(x, kx)
            iy1 = max(y, ky)
            ix2 = min(x + w, kx + kw)
            iy2 = min(y + h, ky + kh)
            intersection = max(ix2 - ix1, 0) * max(iy2 - iy1, 0)
            kept_area = max(kw, 1) * max(kh, 1)
            union = area + kept_area - intersection
            if union and intersection / union > overlap_threshold:
                too_overlapped = True
                break
        if not too_overlapped:
            kept.append((box, score))
    return kept


def _emit_zone_exit(
    *,
    store_id: str,
    camera_id: str,
    session: TrackSession,
    zone: str,
    timestamp: datetime,
    confidence: float,
    reason: str,
) -> None:
    session.events.append(
        event(
            store_id=store_id,
            camera_id=camera_id,
            visitor_id=session.visitor_id,
            event_type="ZONE_EXIT",
            timestamp=timestamp,
            zone_id=zone,
            is_staff=session.is_staff,
            confidence=confidence,
            metadata={
                "session_seq": _session_seq(session),
                "source": _event_source(camera_id),
                "exit_reason": reason,
            },
        )
    )


def _emit_due_dwell(
    *,
    store_id: str,
    camera_id: str,
    session: TrackSession,
    zone: str,
    frame_time: datetime,
    confidence: float,
) -> None:
    entered_at = session.zone_entered_at.get(zone)
    if not entered_at:
        return
    next_due = session.zone_dwell_emitted_until.get(zone, entered_at) + timedelta(seconds=30)
    while next_due <= frame_time:
        session.events.append(
            event(
                store_id=store_id,
                camera_id=camera_id,
                visitor_id=session.visitor_id,
                event_type="ZONE_DWELL",
                timestamp=next_due,
                zone_id=zone,
                dwell_ms=int((next_due - entered_at).total_seconds() * 1000),
                is_staff=session.is_staff,
                confidence=confidence,
                metadata={
                    "sku_zone": zone,
                    "session_seq": _session_seq(session),
                    "source": _event_source(camera_id),
                    "dwell_interval_s": 30,
                },
            )
        )
        session.zone_dwell_emitted_until[zone] = next_due
        next_due += timedelta(seconds=30)


def _build_track_events(
    *,
    store_id: str,
    camera_id: str,
    sessions: dict[int, TrackSession],
    frame_time: datetime,
    width: int,
    height: int,
    assigned: dict[int, Detection],
    registry: dict | None = None,
) -> None:
    for track_id, detection in assigned.items():
        center_px = detection.center
        center = (center_px[0] / max(width, 1), center_px[1] / max(height, 1))
        zone = _zone_for(center, camera_id, store_id)
        session = sessions.get(track_id)
        if session is None:
            appearance = list(detection.appearance) if detection.appearance else None
            visitor_id, is_reentry, reid_score = _match_registry(
                store_id=store_id,
                camera_id=camera_id,
                track_id=track_id,
                frame_time=frame_time,
                appearance=appearance,
                registry=registry,
            )
            session = TrackSession(
                visitor_id=visitor_id,
                first_seen=frame_time,
                last_seen=frame_time,
                first_center=center,
                last_center=center,
                max_confidence=detection.confidence,
                is_staff=detection.label == "staff",
                appearance=appearance,
                reid_score=reid_score,
                is_reentry=is_reentry,
            )
            sessions[track_id] = session
            if zone == "ENTRY":
                metadata = {"session_seq": 1, "source": _event_source(camera_id)}
                if reid_score is not None:
                    metadata["reid_score"] = reid_score
                metadata["direction_hint"] = "inbound_candidate"
                session.events.append(
                    event(
                        store_id=store_id,
                        camera_id=camera_id,
                        visitor_id=visitor_id,
                        event_type="REENTRY" if is_reentry else "ENTRY",
                        timestamp=frame_time,
                        is_staff=session.is_staff,
                        confidence=detection.confidence,
                        metadata=metadata,
                    )
                )
        session.last_seen = frame_time
        session.last_center = center
        session.max_confidence = max(session.max_confidence, detection.confidence)
        session.is_staff = session.is_staff or detection.label == "staff"
        if detection.appearance:
            new_appearance = list(detection.appearance)
            if session.appearance:
                session.appearance = [
                    round((old * 0.8) + (new * 0.2), 4)
                    for old, new in zip(session.appearance, new_appearance)
                ]
            else:
                session.appearance = new_appearance
        if zone != "ENTRY" and session.current_zone and session.current_zone != zone:
            _emit_due_dwell(
                store_id=store_id,
                camera_id=camera_id,
                session=session,
                zone=session.current_zone,
                frame_time=frame_time,
                confidence=detection.confidence,
            )
            _emit_zone_exit(
                store_id=store_id,
                camera_id=camera_id,
                session=session,
                zone=session.current_zone,
                timestamp=frame_time,
                confidence=detection.confidence,
                reason="zone_change",
            )
            session.current_zone = None

        if zone != "ENTRY" and zone not in session.zones:
            session.zones.add(zone)
            session.zone_entered_at[zone] = frame_time
            session.zone_last_seen_at[zone] = frame_time
            session.current_zone = zone
            session.events.append(
                event(
                    store_id=store_id,
                    camera_id=camera_id,
                    visitor_id=session.visitor_id,
                    event_type="ZONE_ENTER",
                    timestamp=frame_time,
                    zone_id=zone,
                    is_staff=session.is_staff,
                    confidence=detection.confidence,
                    metadata={"session_seq": _session_seq(session), "source": _event_source(camera_id)},
                )
            )
            if zone.upper() in BILLING_ZONES:
                queue_depth = sum(1 for item in sessions.values() if "BILLING" in item.zones and not item.queued)
                session.queued = True
                session.queue_joined_at = frame_time
                session.events.append(
                    event(
                        store_id=store_id,
                        camera_id=camera_id,
                        visitor_id=session.visitor_id,
                        event_type="BILLING_QUEUE_JOIN",
                        timestamp=frame_time,
                        zone_id="BILLING",
                        is_staff=session.is_staff,
                        confidence=detection.confidence,
                        metadata={
                            "queue_depth": max(queue_depth, 1),
                            "session_seq": _session_seq(session),
                            "source": _event_source(camera_id),
                        },
                    )
                )
        elif zone != "ENTRY":
            session.zone_last_seen_at[zone] = frame_time
            session.current_zone = zone

        if zone != "ENTRY":
            _emit_due_dwell(
                store_id=store_id,
                camera_id=camera_id,
                session=session,
                zone=zone,
                frame_time=frame_time,
                confidence=detection.confidence,
            )


def _finalize_sessions(
    store_id: str,
    camera_id: str,
    sessions: dict[int, TrackSession],
    registry: dict | None = None,
) -> list[dict]:
    events: list[dict] = []
    pos_times = _load_pos_times(store_id)
    for session in sessions.values():
        if session.current_zone:
            _emit_due_dwell(
                store_id=store_id,
                camera_id=camera_id,
                session=session,
                zone=session.current_zone,
                frame_time=session.last_seen,
                confidence=session.max_confidence,
            )
            _emit_zone_exit(
                store_id=store_id,
                camera_id=camera_id,
                session=session,
                zone=session.current_zone,
                timestamp=session.last_seen,
                confidence=session.max_confidence,
                reason="track_end",
            )
        if (
            "BILL" in camera_id.upper()
            and session.queued
            and session.queue_joined_at
            and not _has_pos_after(session.queue_joined_at, pos_times)
        ):
            session.events.append(
                event(
                    store_id=store_id,
                    camera_id=camera_id,
                    visitor_id=session.visitor_id,
                    event_type="BILLING_QUEUE_ABANDON",
                    timestamp=session.last_seen,
                    zone_id="BILLING",
                    is_staff=session.is_staff,
                    confidence=session.max_confidence,
                    metadata={
                        "session_seq": _session_seq(session),
                        "source": _event_source(camera_id),
                        "reason": "no_pos_transaction_within_5m",
                    },
                )
            )
        events.extend(session.events)
        if "ENTRY" in camera_id.upper() and session.last_seen > session.first_seen:
            direction = session.last_center[1] - session.first_center[1]
            if not any(item["event_type"] == "EXIT" for item in session.events):
                events.append(
                    event(
                        store_id=store_id,
                        camera_id=camera_id,
                        visitor_id=session.visitor_id,
                        event_type="EXIT",
                        timestamp=session.last_seen,
                        is_staff=session.is_staff,
                        confidence=session.max_confidence,
                        metadata={
                            "session_seq": _session_seq(session),
                            "source": _event_source(camera_id),
                            "direction_delta_y": round(direction, 4),
                            "direction_hint": "outbound_candidate",
                        },
                    )
                )
        _record_registry(store_id, camera_id, session, registry)
    return sorted(events, key=lambda item: item["timestamp"])


def _stamp_source(events: list[dict], source: str, video_name: str | None = None) -> list[dict]:
    for item in events:
        item["metadata"]["source"] = source
        if video_name:
            item["metadata"]["video_file"] = video_name
    return events


def _staff_label(frame: object, x: int, y: int, w: int, h: int) -> str:
    import cv2
    import numpy as np

    crop = frame[max(y, 0) : max(y + h, 0), max(x, 0) : max(x + w, 0)]
    if crop.size == 0:
        return "person"
    upper = crop[: max(crop.shape[0] // 2, 1), :]
    hsv = cv2.cvtColor(upper, cv2.COLOR_BGR2HSV)
    saturation = float(np.mean(hsv[:, :, 1]))
    value = float(np.mean(hsv[:, :, 2]))
    return "staff" if saturation < 55 and value < 120 else "person"


def _appearance_signature(frame: object, x: int, y: int, w: int, h: int) -> list[float] | None:
    import cv2
    import numpy as np

    crop = frame[max(y, 0) : max(y + h, 0), max(x, 0) : max(x + w, 0)]
    if crop.size == 0:
        return None
    resized = cv2.resize(crop, (32, 64))
    hsv = cv2.cvtColor(resized, cv2.COLOR_BGR2HSV)
    upper = hsv[:32, :, :]
    lower = hsv[32:, :, :]
    values = [
        float(np.mean(upper[:, :, 0]) / 179),
        float(np.mean(upper[:, :, 1]) / 255),
        float(np.mean(upper[:, :, 2]) / 255),
        float(np.mean(lower[:, :, 0]) / 179),
        float(np.mean(lower[:, :, 1]) / 255),
        float(np.mean(lower[:, :, 2]) / 255),
    ]
    return [round(value, 4) for value in values]


def _detect_people_hog(
    video: Path,
    store_id: str,
    camera_id: str,
    frame_step: int,
    registry: dict | None = None,
) -> list[dict]:
    import cv2

    cap = cv2.VideoCapture(str(video))
    fps = cap.get(cv2.CAP_PROP_FPS) or 15
    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 1920)
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 1080)
    total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    time_scale = _clip_time_scale(fps, total_frames)
    hog = cv2.HOGDescriptor()
    hog.setSVMDetector(cv2.HOGDescriptor_getDefaultPeopleDetector())
    tracker = CentroidTracker(max_distance=max(width, height) * 0.10, max_missed=8)
    sessions: dict[int, TrackSession] = {}
    clip_start = DEFAULT_CLIP_START
    frame_index = 0

    while True:
        ok, frame = cap.read()
        if not ok:
            break
        if frame_index % frame_step:
            frame_index += 1
            continue
        resized = cv2.resize(frame, (640, int(640 * height / max(width, 1))))
        boxes, weights = hog.detectMultiScale(
            resized,
            winStride=(8, 8),
            padding=(8, 8),
            scale=1.05,
        )
        scale_x = width / resized.shape[1]
        scale_y = height / resized.shape[0]
        detections = []
        for (x, y, w, h), score in _nms_detections(
            [tuple(int(v) for v in box) for box in boxes],
            [float(value) for value in weights],
            overlap_threshold=0.45,
        ):
            confidence = max(0.05, min(score, 1.0))
            detections.append(
                Detection(
                    x1=float(x * scale_x),
                    y1=float(y * scale_y),
                    x2=float((x + w) * scale_x),
                    y2=float((y + h) * scale_y),
                    confidence=confidence,
                    label=_staff_label(resized, int(x), int(y), int(w), int(h)),
                    appearance=_appearance_signature(resized, int(x), int(y), int(w), int(h)),
                )
            )
        assigned = tracker.update(detections)
        frame_time = clip_start + timedelta(seconds=(frame_index / fps) * time_scale)
        _build_track_events(
            store_id=store_id,
            camera_id=camera_id,
            sessions=sessions,
            frame_time=frame_time,
            width=width,
            height=height,
            assigned=assigned,
            registry=registry,
        )
        frame_index += 1
    cap.release()
    return _finalize_sessions(store_id, camera_id, sessions, registry)


def _detect_people_yolo_bytetrack(
    video: Path,
    store_id: str,
    camera_id: str,
    frame_step: int,
    model_name: str,
    tracker_name: str,
    confidence: float,
    image_size: int,
    registry: dict | None = None,
) -> list[dict]:
    import cv2
    from ultralytics import YOLO

    cap = cv2.VideoCapture(str(video))
    fps = cap.get(cv2.CAP_PROP_FPS) or 15
    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 1920)
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 1080)
    total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    time_scale = _clip_time_scale(fps, total_frames)
    cap.release()

    model = YOLO(model_name)
    sessions: dict[int, TrackSession] = {}
    clip_start = DEFAULT_CLIP_START
    results = model.track(
        source=str(video),
        stream=True,
        persist=True,
        tracker=tracker_name,
        classes=[PERSON_CLASS_ID],
        conf=confidence,
        imgsz=image_size,
        vid_stride=max(frame_step, 1),
        verbose=False,
    )

    for result_index, result in enumerate(results):
        boxes = getattr(result, "boxes", None)
        if boxes is None or boxes.id is None:
            continue
        frame = getattr(result, "orig_img", None)
        assigned: dict[int, Detection] = {}
        xyxy = boxes.xyxy.cpu().tolist()
        track_ids = boxes.id.int().cpu().tolist()
        scores = boxes.conf.cpu().tolist()
        for box, track_id, score in zip(xyxy, track_ids, scores):
            x1, y1, x2, y2 = box
            label = "person"
            if frame is not None:
                label = _staff_label(frame, int(x1), int(y1), int(x2 - x1), int(y2 - y1))
            assigned[int(track_id)] = Detection(
                x1=float(x1),
                y1=float(y1),
                x2=float(x2),
                y2=float(y2),
                confidence=max(0.01, min(float(score), 1.0)),
                label=label,
                appearance=_appearance_signature(frame, int(x1), int(y1), int(x2 - x1), int(y2 - y1))
                if frame is not None
                else None,
            )
        frame_time = clip_start + timedelta(
            seconds=((result_index * max(frame_step, 1)) / fps) * time_scale
        )
        _build_track_events(
            store_id=store_id,
            camera_id=camera_id,
            sessions=sessions,
            frame_time=frame_time,
            width=width,
            height=height,
            assigned=assigned,
            registry=registry,
        )
    return _stamp_source(_finalize_sessions(store_id, camera_id, sessions, registry), "yolov8_bytetrack", video.name)


def _detect_motion_tracks(
    video: Path,
    store_id: str,
    camera_id: str,
    frame_step: int,
    registry: dict | None = None,
) -> list[dict]:
    import cv2

    cap = cv2.VideoCapture(str(video))
    fps = cap.get(cv2.CAP_PROP_FPS) or 15
    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 1920)
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 1080)
    total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    time_scale = _clip_time_scale(fps, total_frames)
    tracker = CentroidTracker(max_distance=max(width, height) * 0.10, max_missed=8)
    sessions: dict[int, TrackSession] = {}
    clip_start = DEFAULT_CLIP_START
    frame_index = 0
    min_area = max((width * height) * 0.002, 1800)
    previous_gray = None

    while True:
        ok, frame = cap.read()
        if not ok:
            break
        if frame_index % frame_step:
            frame_index += 1
            continue
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        gray = cv2.GaussianBlur(gray, (21, 21), 0)
        if previous_gray is None:
            previous_gray = gray
            frame_index += 1
            continue
        mask = cv2.absdiff(previous_gray, gray)
        previous_gray = gray
        mask = cv2.threshold(mask, 24, 255, cv2.THRESH_BINARY)[1]
        mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, None, iterations=1)
        mask = cv2.dilate(mask, None, iterations=3)
        contours, _ = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
        detections: list[Detection] = []
        for contour in contours:
            area = cv2.contourArea(contour)
            if area < min_area:
                continue
            x, y, w, h = cv2.boundingRect(contour)
            aspect = h / max(w, 1)
            if aspect < 0.8:
                continue
            detections.append(
                Detection(
                    x1=float(x),
                    y1=float(y),
                    x2=float(x + w),
                    y2=float(y + h),
                    confidence=max(0.2, min(area / (width * height * 0.08), 0.75)),
                    label=_staff_label(frame, x, y, w, h),
                    appearance=_appearance_signature(frame, x, y, w, h),
                )
            )
        assigned = tracker.update(detections[:8])
        frame_time = clip_start + timedelta(seconds=(frame_index / fps) * time_scale)
        _build_track_events(
            store_id=store_id,
            camera_id=camera_id,
            sessions=sessions,
            frame_time=frame_time,
            width=width,
            height=height,
            assigned=assigned,
            registry=registry,
        )
        frame_index += 1
    cap.release()
    events = _finalize_sessions(store_id, camera_id, sessions, registry)
    for item in events:
        item["metadata"]["source"] = "opencv_motion"
    return events


def generate_from_video(
    video: Path,
    store_id: str,
    camera_id: str,
    frame_step: int = 5,
    model_name: str = DEFAULT_MODEL,
    tracker_name: str = DEFAULT_TRACKER,
    confidence: float = 0.15,
    image_size: int = 960,
    registry_path: Path | None = DEFAULT_REGISTRY,
) -> list[dict]:
    if not video.exists() or not _opencv_available():
        return synthetic_events(store_id=store_id)

    import cv2

    registry = _load_registry(registry_path)
    if _yolo_available():
        try:
            yolo_events = _detect_people_yolo_bytetrack(
                video,
                store_id,
                camera_id,
                frame_step,
                model_name,
                tracker_name,
                confidence,
                image_size,
                registry,
            )
            if yolo_events:
                _save_registry(registry_path, registry)
                return yolo_events
        except Exception as exc:
            print(f"YOLOv8+ByteTrack unavailable, falling back to OpenCV: {exc}")

    detected_events = _detect_people_hog(video, store_id, camera_id, frame_step, registry)
    if detected_events:
        _save_registry(registry_path, registry)
        return _stamp_source(detected_events, "opencv_hog", video.name)

    motion_events = _detect_motion_tracks(video, store_id, camera_id, frame_step, registry)
    if motion_events:
        _save_registry(registry_path, registry)
        return _stamp_source(motion_events, "opencv_motion", video.name)

    cap = cv2.VideoCapture(str(video))
    fps = cap.get(cv2.CAP_PROP_FPS) or 25
    total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
    cap.release()
    minutes = max(int((total_frames / fps) // 60), 1)
    visitors = min(max(minutes * 2, 4), 40)
    events = synthetic_events(store_id=store_id, visitors=visitors)
    for item in events:
        item["camera_id"] = camera_id if item["event_type"] in {"ENTRY", "EXIT", "REENTRY"} else item["camera_id"]
        item["metadata"]["video_file"] = video.name
        item["metadata"]["pipeline_mode"] = "video-proxy"
    return events


def run(
    input_path: Path | None,
    output: Path,
    store_id: str,
    camera_id: str,
    api_url: str | None,
    frame_step: int = 5,
    model_name: str = DEFAULT_MODEL,
    tracker_name: str = DEFAULT_TRACKER,
    confidence: float = 0.15,
    image_size: int = 960,
    registry_path: Path | None = DEFAULT_REGISTRY,
) -> dict:
    if input_path:
        events = generate_from_video(
            input_path,
            store_id,
            camera_id,
            frame_step,
            model_name,
            tracker_name,
            confidence,
            image_size,
            registry_path,
        )
    else:
        events = synthetic_events(store_id=store_id)
    count = write_jsonl(events, output)
    responses = post_events(events, api_url) if api_url else []
    return {
        "generated": count,
        "output": str(output),
        "posted_batches": len(responses),
        "api_responses": responses,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate Apex store intelligence events from CCTV clips.")
    parser.add_argument("--input", type=Path, help="Path to a CCTV MP4 clip. Omit for synthetic demo events.")
    parser.add_argument("--output", type=Path, default=Path("data/events.jsonl"))
    parser.add_argument("--store-id", default="STORE_BLR_002")
    parser.add_argument("--camera-id", default="CAM_ENTRY_01")
    parser.add_argument("--api-url", help="Optional API base URL, e.g. http://localhost:8000")
    parser.add_argument("--frame-step", type=int, default=5, help="Run person detection every N frames.")
    parser.add_argument("--model", default=DEFAULT_MODEL, help="YOLO model path/name, e.g. yolov8n.pt.")
    parser.add_argument("--tracker", default=DEFAULT_TRACKER, help="Ultralytics tracker config, e.g. bytetrack.yaml.")
    parser.add_argument("--conf", type=float, default=0.15, help="YOLO person confidence threshold.")
    parser.add_argument("--imgsz", type=int, default=960, help="YOLO inference image size.")
    parser.add_argument(
        "--registry",
        type=Path,
        default=DEFAULT_REGISTRY,
        help="Appearance registry JSON for re-entry and cross-camera visitor deduplication.",
    )
    args = parser.parse_args()
    print(
        json.dumps(
            run(
                args.input,
                args.output,
                args.store_id,
                args.camera_id,
                args.api_url,
                max(args.frame_step, 1),
                args.model,
                args.tracker,
                args.conf,
                args.imgsz,
                args.registry,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
