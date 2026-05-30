from __future__ import annotations

from dataclasses import dataclass
from math import hypot
from typing import Sequence


@dataclass
class Detection:
    x1: float
    y1: float
    x2: float
    y2: float
    confidence: float
    label: str = "person"
    appearance: Sequence[float] | None = None

    @property
    def center(self) -> tuple[float, float]:
        return ((self.x1 + self.x2) / 2, (self.y1 + self.y2) / 2)


class CentroidTracker:
    def __init__(self, max_distance: float = 80.0, max_missed: int = 12) -> None:
        self.max_distance = max_distance
        self.max_missed = max_missed
        self._next_id = 1
        self.tracks: dict[int, dict] = {}

    def update(self, detections: list[Detection]) -> dict[int, Detection]:
        assigned: dict[int, Detection] = {}
        remaining = detections[:]
        for track_id, track in list(self.tracks.items()):
            if not remaining:
                track["missed"] += 1
                continue
            tx, ty = track["center"]
            best = min(remaining, key=lambda det: hypot(det.center[0] - tx, det.center[1] - ty))
            distance = hypot(best.center[0] - tx, best.center[1] - ty)
            if distance <= self.max_distance:
                remaining.remove(best)
                track["center"] = best.center
                track["missed"] = 0
                assigned[track_id] = best
            else:
                track["missed"] += 1

        for detection in remaining:
            track_id = self._next_id
            self._next_id += 1
            self.tracks[track_id] = {"center": detection.center, "missed": 0}
            assigned[track_id] = detection

        for track_id, track in list(self.tracks.items()):
            if track["missed"] > self.max_missed:
                del self.tracks[track_id]
        return assigned
