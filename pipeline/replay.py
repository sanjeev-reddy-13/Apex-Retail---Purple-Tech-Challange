from __future__ import annotations

import argparse
import json
from pathlib import Path

from pipeline.emit import read_jsonl, replay_events


def run(path: Path, api_url: str, delay_seconds: float, batch_size: int) -> dict:
    events = read_jsonl(path)
    responses = replay_events(events, api_url, delay_seconds=delay_seconds, batch_size=batch_size)
    return {
        "events": len(events),
        "posted_batches": len(responses),
        "api_responses": responses,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay JSONL events into the API in simulated real time.")
    parser.add_argument("path", type=Path)
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--delay", type=float, default=1.0)
    parser.add_argument("--batch-size", type=int, default=1)
    args = parser.parse_args()
    print(json.dumps(run(args.path, args.api_url, max(args.delay, 0), max(args.batch_size, 1)), indent=2))


if __name__ == "__main__":
    main()
