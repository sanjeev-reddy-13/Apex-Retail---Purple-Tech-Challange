from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pipeline.detect import DEFAULT_MODEL, DEFAULT_REGISTRY, DEFAULT_TRACKER, generate_from_video
from pipeline.emit import post_events, write_jsonl


DEFAULT_CAMERA_MAP = {
    "CAM 1 - zone.mp4": "ST1008_ZONE_01",
    "CAM 2 - zone.mp4": "ST1008_ZONE_02",
    "CAM 3 - entry.mp4": "ST1008_ENTRY_01",
    "CAM 5 - billing.mp4": "ST1008_BILLING_01",
    "billing_area.mp4": "ST2001_BILLING_01",
    "entry 1.mp4": "ST2001_ENTRY_01",
    "entry 2.mp4": "ST2001_ENTRY_02",
    "zone.mp4": "ST2001_ZONE_01",
    # Backward-compatible names from the first resource package.
    "CAM 3.mp4": "CAM_ENTRY_01",
    "CAM 1.mp4": "CAM_FLOOR_01",
    "CAM 5.mp4": "CAM_BILLING_01",
    "CAM 2.mp4": "CAM_FLOOR_02",
    "CAM 4.mp4": "CAM_STORE",
}

DEFAULT_STORE_MAP = {
    "Store 1": "ST1008",
    "Store 2": "ST2001",
}

CAMERA_PLACES = {
    "CAM 1 - zone.mp4": "zone",
    "CAM 2 - zone.mp4": "zone",
    "CAM 3 - entry.mp4": "entry",
    "CAM 5 - billing.mp4": "billing",
    "billing_area.mp4": "billing",
    "entry 1.mp4": "entry",
    "entry 2.mp4": "entry",
    "zone.mp4": "zone",
}


def _camera_id_for(video: Path, camera_map: dict[str, str]) -> str:
    return camera_map.get(video.name, f"CAM_{video.stem.upper().replace(' ', '_')}")


def _camera_place_for(video: Path) -> str:
    if video.name in CAMERA_PLACES:
        return CAMERA_PLACES[video.name]
    stem = video.stem.lower()
    if "entry" in stem:
        return "entry"
    if "bill" in stem:
        return "billing"
    if "zone" in stem:
        return "zone"
    return "unknown"


def _store_id_for(input_dir: Path, store_id: str, store_map: dict[str, str]) -> str:
    return store_map.get(input_dir.name, store_id)


def _load_camera_map(path: Path | None) -> dict[str, str]:
    if path is None:
        return DEFAULT_CAMERA_MAP
    with path.open(encoding="utf-8") as handle:
        loaded = json.load(handle)
    if not isinstance(loaded, dict):
        raise ValueError("camera map must be a JSON object of filename to camera_id")
    return {str(key): str(value) for key, value in loaded.items()}


def _load_store_map(path: Path | None) -> dict[str, str]:
    if path is None:
        return DEFAULT_STORE_MAP
    with path.open(encoding="utf-8") as handle:
        loaded = json.load(handle)
    if not isinstance(loaded, dict):
        raise ValueError("store map must be a JSON object of folder name to store_id")
    return {str(key): str(value) for key, value in loaded.items()}


def run_all(
    input_dir: Path,
    output: Path,
    store_id: str,
    api_url: str | None,
    frame_step: int,
    model_name: str,
    tracker_name: str,
    confidence: float,
    image_size: int,
    registry_path: Path | None,
    camera_map: dict[str, str],
) -> dict:
    videos = sorted(input_dir.glob("*.mp4"))
    all_events: list[dict] = []
    per_clip: list[dict] = []
    for video in videos:
        camera_id = _camera_id_for(video, camera_map)
        camera_place = _camera_place_for(video)
        events = generate_from_video(
            video=video,
            store_id=store_id,
            camera_id=camera_id,
            frame_step=frame_step,
            model_name=model_name,
            tracker_name=tracker_name,
            confidence=confidence,
            image_size=image_size,
            registry_path=registry_path,
        )
        for item in events:
            metadata = item.setdefault("metadata", {})
            metadata["store_folder"] = input_dir.name
            metadata["camera_place"] = camera_place
            metadata["video_file"] = video.name
        all_events.extend(events)
        per_clip.append(
            {
                "video": video.name,
                "camera_id": camera_id,
                "camera_place": camera_place,
                "events": len(events),
            }
        )

    all_events.sort(key=lambda item: (item["timestamp"], item["camera_id"], item["visitor_id"]))
    count = write_jsonl(all_events, output)
    responses = post_events(all_events, api_url) if api_url else []
    return {
        "clips": per_clip,
        "generated": count,
        "output": str(output),
        "posted_batches": len(responses),
        "api_responses": responses,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


def run_dataset(
    input_dirs: list[Path],
    output: Path,
    default_store_id: str,
    api_url: str | None,
    frame_step: int,
    model_name: str,
    tracker_name: str,
    confidence: float,
    image_size: int,
    registry_dir: Path,
    camera_map: dict[str, str],
    store_map: dict[str, str],
) -> dict:
    all_events: list[dict] = []
    stores: list[dict] = []
    for input_dir in input_dirs:
        store_id = _store_id_for(input_dir, default_store_id, store_map)
        registry_path = registry_dir / f"{store_id}_visitor_registry.json"
        store_output = output.parent / f"{store_id.lower()}_events.jsonl"
        result = run_all(
            input_dir=input_dir,
            output=store_output,
            store_id=store_id,
            api_url=None,
            frame_step=frame_step,
            model_name=model_name,
            tracker_name=tracker_name,
            confidence=confidence,
            image_size=image_size,
            registry_path=registry_path,
            camera_map=camera_map,
        )
        stores.append({"store_id": store_id, "input_dir": str(input_dir), **result})
        with store_output.open(encoding="utf-8") as handle:
            all_events.extend(json.loads(line) for line in handle if line.strip())

    all_events.sort(key=lambda item: (item["store_id"], item["timestamp"], item["camera_id"], item["visitor_id"]))
    count = write_jsonl(all_events, output)
    responses = post_events(all_events, api_url) if api_url else []
    return {
        "stores": stores,
        "generated": count,
        "output": str(output),
        "posted_batches": len(responses),
        "api_responses": responses,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate one combined event stream from all CCTV clips.")
    parser.add_argument("--input-dir", type=Path, action="append", default=None)
    parser.add_argument("--output", type=Path, default=Path("data/all_cctv_events.jsonl"))
    parser.add_argument("--store-id", default="ST1008")
    parser.add_argument("--api-url", help="Optional API base URL, e.g. http://localhost:8000")
    parser.add_argument("--frame-step", type=int, default=5)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--tracker", default=DEFAULT_TRACKER)
    parser.add_argument("--conf", type=float, default=0.15)
    parser.add_argument("--imgsz", type=int, default=960)
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument(
        "--camera-map",
        type=Path,
        help="Optional JSON mapping clip filename to camera_id.",
    )
    parser.add_argument(
        "--store-map",
        type=Path,
        help="Optional JSON mapping input folder name to store_id.",
    )
    parser.add_argument(
        "--registry-dir",
        type=Path,
        default=Path("data"),
        help="Directory for per-store visitor registries when multiple input folders are processed.",
    )
    args = parser.parse_args()
    input_dirs = args.input_dir or [Path("Store 1"), Path("Store 2")]
    camera_map = _load_camera_map(args.camera_map)
    store_map = _load_store_map(args.store_map)
    if len(input_dirs) > 1:
        payload = run_dataset(
            input_dirs=input_dirs,
            output=args.output,
            default_store_id=args.store_id,
            api_url=args.api_url,
            frame_step=max(args.frame_step, 1),
            model_name=args.model,
            tracker_name=args.tracker,
            confidence=args.conf,
            image_size=args.imgsz,
            registry_dir=args.registry_dir,
            camera_map=camera_map,
            store_map=store_map,
        )
    else:
        payload = run_all(
            input_dir=input_dirs[0],
            output=args.output,
            store_id=_store_id_for(input_dirs[0], args.store_id, store_map),
            api_url=args.api_url,
            frame_step=max(args.frame_step, 1),
            model_name=args.model,
            tracker_name=args.tracker,
            confidence=args.conf,
            image_size=args.imgsz,
            registry_path=args.registry,
            camera_map=camera_map,
        )
    print(
        json.dumps(
            payload,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
