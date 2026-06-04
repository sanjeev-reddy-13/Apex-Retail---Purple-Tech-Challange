# PROMPT: Test the lightweight CCTV event generator and centroid tracker without requiring model weights or video files.
# CHANGES MADE: Added deterministic assertions for schema-shaped events and simple track continuity.

from __future__ import annotations

from pathlib import Path
from datetime import datetime, timedelta, timezone

import numpy as np

from pipeline.detect import (
    DEFAULT_TRACKER,
    TrackSession,
    _build_track_events,
    _appearance_distance,
    _clip_time_scale,
    _finalize_sessions,
    _has_pos_after,
    _load_registry,
    _match_registry,
    _nms_detections,
    _record_registry,
    _save_registry,
    _staff_label,
    _stamp_source,
    _zone_for,
)
from pipeline.detect import run
from pipeline.emit import read_jsonl, synthetic_events
from pipeline.replay import run as replay_run
from pipeline.run_all import DEFAULT_CAMERA_MAP, _camera_id_for, run_all
from pipeline.tracker import CentroidTracker, Detection


def test_synthetic_pipeline_writes_jsonl(tmp_path: Path):
    output = tmp_path / "events.jsonl"
    result = run(None, output, "ST1008", "ST1008_ENTRY_01", None)
    events = read_jsonl(output)
    assert result["generated"] == len(events)
    assert {item["event_type"] for item in events} >= {"ENTRY", "EXIT", "ZONE_DWELL"}


def test_centroid_tracker_keeps_nearby_track_id():
    tracker = CentroidTracker(max_distance=20)
    first = tracker.update([Detection(0, 0, 10, 10, 0.9)])
    second = tracker.update([Detection(2, 2, 12, 12, 0.8)])
    assert list(first) == list(second)


def test_generated_events_have_required_fields():
    item = synthetic_events(visitors=1)[0]
    assert item["event_id"]
    assert item["store_id"] == "ST1008"
    assert item["confidence"] <= 1


def test_video_helpers_emit_zone_dwell_and_staff_labels():
    assert _zone_for((0.2, 0.5), "CAM_FLOOR_01") == "SKINCARE"
    assert _zone_for((0.8, 0.5), "CAM_BILLING_01") == "BILLING"

    dark_uniform = np.zeros((80, 40, 3), dtype=np.uint8)
    assert _staff_label(dark_uniform, 0, 0, 40, 80) == "staff"

    now = datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc)
    sessions: dict[int, TrackSession] = {}
    detection = Detection(10, 10, 30, 70, 0.7, "person")
    _build_track_events(
        store_id="ST1008",
        camera_id="CAM_BILLING_01",
        sessions=sessions,
        frame_time=now,
        width=100,
        height=100,
        assigned={1: detection},
    )
    _build_track_events(
        store_id="STORE_BLR_002",
        camera_id="CAM_BILLING_01",
        sessions=sessions,
        frame_time=now + timedelta(seconds=31),
        width=100,
        height=100,
        assigned={1: detection},
    )
    event_types = {item["event_type"] for item in sessions[1].events}
    assert {"ZONE_ENTER", "BILLING_QUEUE_JOIN", "ZONE_DWELL"} <= event_types


def test_video_events_emit_repeated_dwell_zone_exit_and_abandon():
    now = datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc)
    sessions: dict[int, TrackSession] = {}
    left = Detection(5, 10, 25, 70, 0.7, "person")
    middle = Detection(45, 10, 65, 70, 0.72, "person")

    _build_track_events(
        store_id="ST1008",
        camera_id="CAM_FLOOR_01",
        sessions=sessions,
        frame_time=now,
        width=100,
        height=100,
        assigned={1: left},
    )
    _build_track_events(
        store_id="ST1008",
        camera_id="CAM_FLOOR_01",
        sessions=sessions,
        frame_time=now + timedelta(seconds=61),
        width=100,
        height=100,
        assigned={1: left},
    )
    _build_track_events(
        store_id="STORE_BLR_002",
        camera_id="CAM_FLOOR_01",
        sessions=sessions,
        frame_time=now + timedelta(seconds=70),
        width=100,
        height=100,
        assigned={1: middle},
    )

    events = sessions[1].events
    skincare_dwell = [
        item
        for item in events
        if item["event_type"] == "ZONE_DWELL" and item["zone_id"] == "SKINCARE"
    ]
    assert [item["dwell_ms"] for item in skincare_dwell] == [30000, 60000]
    assert any(item["event_type"] == "ZONE_EXIT" and item["zone_id"] == "SKINCARE" for item in events)

    billing_sessions: dict[int, TrackSession] = {}
    _build_track_events(
        store_id="STORE_NO_POS",
        camera_id="CAM_BILLING_01",
        sessions=billing_sessions,
        frame_time=now,
        width=100,
        height=100,
        assigned={1: middle},
    )
    finalized = _finalize_sessions("STORE_NO_POS", "CAM_BILLING_01", billing_sessions)
    assert any(item["event_type"] == "BILLING_QUEUE_ABANDON" for item in finalized)


def test_detection_quality_helpers():
    assert _has_pos_after(
        datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc),
        [datetime(2026, 4, 10, 12, 4, tzinfo=timezone.utc)],
    )
    kept = _nms_detections(
        [(0, 0, 20, 20), (1, 1, 20, 20), (50, 50, 10, 10)],
        [0.9, 0.8, 0.7],
    )
    assert [box for box, _ in kept] == [(0, 0, 20, 20), (50, 50, 10, 10)]
    assert _clip_time_scale(10, 100) == 120
    assert _clip_time_scale(15, 18_000) == 1


def test_source_stamping_and_tracker_default():
    rows = [{"metadata": {}, "event_type": "ENTRY"}]
    stamped = _stamp_source(rows, "yolov8_bytetrack", "CAM 1.mp4")
    assert DEFAULT_TRACKER == "bytetrack.yaml"
    assert stamped[0]["metadata"]["source"] == "yolov8_bytetrack"
    assert stamped[0]["metadata"]["video_file"] == "CAM 1.mp4"


def test_registry_matches_reentry_and_cross_camera_identity():
    now = datetime(2026, 4, 10, 12, 0, tzinfo=timezone.utc)
    registry = {"visitors": []}
    session = TrackSession(
        visitor_id="VIS_KEEP",
        first_seen=now,
        last_seen=now,
        first_center=(0.5, 0.1),
        last_center=(0.5, 0.9),
        max_confidence=0.9,
        appearance=[0.1, 0.2, 0.3, 0.1, 0.2, 0.3],
    )
    _record_registry("ST1008", "ST1008_ENTRY_01", session, registry)

    visitor_id, is_reentry, score = _match_registry(
        store_id="ST1008",
        camera_id="ST1008_ENTRY_01",
        track_id=99,
        frame_time=now + timedelta(minutes=5),
        appearance=[0.11, 0.2, 0.3, 0.1, 0.2, 0.31],
        registry=registry,
    )
    assert visitor_id == "VIS_KEEP"
    assert is_reentry is True
    assert score and score > 0.9

    sessions: dict[int, TrackSession] = {}
    _build_track_events(
        store_id="ST1008",
        camera_id="ST1008_ENTRY_01",
        sessions=sessions,
        frame_time=now + timedelta(minutes=6),
        width=100,
        height=100,
        assigned={1: Detection(40, 70, 60, 95, 0.8, "person", [0.11, 0.2, 0.3, 0.1, 0.2, 0.31])},
        registry=registry,
    )
    assert sessions[1].visitor_id == "VIS_KEEP"
    assert sessions[1].events[0]["event_type"] == "REENTRY"


def test_registry_persistence_and_distance(tmp_path: Path):
    path = tmp_path / "registry.json"
    registry = {"visitors": [{"visitor_id": "VIS_1", "appearance": [0.1, 0.2]}]}
    _save_registry(path, registry)
    assert _load_registry(path)["visitors"][0]["visitor_id"] == "VIS_1"
    assert _load_registry(tmp_path / "missing.json") == {"visitors": []}
    assert _appearance_distance([0.1, 0.2], [0.1, 0.25]) < 0.1
    assert _appearance_distance([0.1], [0.1, 0.2]) == 1.0


def test_replay_posts_events_with_delay_disabled(tmp_path: Path, monkeypatch):
    path = tmp_path / "events.jsonl"
    event_rows = synthetic_events(visitors=1)[:2]
    path.write_text("\n".join(__import__("json").dumps(row) for row in event_rows), encoding="utf-8")

    calls = []

    def fake_replay(events, api_url, *, delay_seconds, batch_size):
        calls.append((len(events), api_url, delay_seconds, batch_size))
        return [{"accepted": len(events)}]

    monkeypatch.setattr("pipeline.replay.replay_events", fake_replay)
    result = replay_run(path, "http://localhost:8000", 0, 1)
    assert result["events"] == 2
    assert result["posted_batches"] == 1
    assert calls == [(2, "http://localhost:8000", 0, 1)]


def test_run_all_uses_shared_registry_and_camera_mapping(tmp_path: Path, monkeypatch):
    input_dir = tmp_path / "clips"
    input_dir.mkdir()
    for name in ["CAM 1.mp4", "CAM 2.mp4"]:
        (input_dir / name).write_bytes(b"video")

    calls = []

    def fake_generate_from_video(**kwargs):
        calls.append(kwargs)
        return [
            {
                "event_id": f"event-{len(calls)}",
                "store_id": kwargs["store_id"],
                "camera_id": kwargs["camera_id"],
                "visitor_id": "VIS_TEST",
                "event_type": "ENTRY",
                "timestamp": f"2026-03-03T14:0{len(calls)}:00Z",
                "zone_id": None,
                "dwell_ms": None,
                "is_staff": False,
                "confidence": 0.9,
                "metadata": {},
            }
        ]

    monkeypatch.setattr("pipeline.run_all.generate_from_video", fake_generate_from_video)
    output = tmp_path / "all.jsonl"
    registry = tmp_path / "registry.json"
    result = run_all(
        input_dir=input_dir,
        output=output,
        store_id="ST1008",
        api_url=None,
        frame_step=5,
        model_name="model.pt",
        tracker_name="bytetrack.yaml",
        confidence=0.15,
        image_size=960,
        registry_path=registry,
        camera_map=DEFAULT_CAMERA_MAP,
    )

    assert result["generated"] == 2
    assert [call["camera_id"] for call in calls] == ["CAM_FLOOR_01", "CAM_FLOOR_02"]
    assert {call["registry_path"] for call in calls} == {registry}
    assert _camera_id_for(Path("unknown clip.mp4"), {}) == "CAM_UNKNOWN_CLIP"
