# PROMPT: Verify the Part E simulated-live replay path without requiring a browser or long-running server.
# CHANGES MADE: Mocked event posting so the test proves JSONL replay batching behavior deterministically.

from __future__ import annotations

from pathlib import Path

from pipeline.emit import synthetic_events, write_jsonl
from pipeline.replay import run


def test_replay_posts_jsonl_events_in_simulated_real_time(tmp_path: Path, monkeypatch):
    events_path = tmp_path / "events.jsonl"
    write_jsonl(synthetic_events(visitors=1)[:3], events_path)
    posted: list[tuple[int, float, int]] = []

    def fake_replay(events, api_url, *, delay_seconds, batch_size):
        posted.append((len(events), delay_seconds, batch_size))
        return [{"accepted": len(events), "duplicates": 0, "rejected": 0, "errors": []}]

    monkeypatch.setattr("pipeline.replay.replay_events", fake_replay)
    result = run(events_path, "http://localhost:8000", delay_seconds=0.5, batch_size=1)
    assert result["events"] == 3
    assert result["posted_batches"] == 1
    assert posted == [(3, 0.5, 1)]
