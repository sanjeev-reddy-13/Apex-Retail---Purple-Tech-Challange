from __future__ import annotations

import json
import time
from urllib.request import urlopen

from rich.console import Console
from rich.live import Live
from rich.table import Table


def metrics(api_url: str, store_id: str) -> dict:
    with urlopen(f"{api_url.rstrip('/')}/stores/{store_id}/metrics", timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def render(data: dict) -> Table:
    table = Table(title=f"Apex Live Metrics - {data['store_id']}")
    table.add_column("Metric")
    table.add_column("Value", justify="right")
    table.add_row("Unique visitors", str(data["unique_visitors"]))
    table.add_row("Conversion rate", f"{data['conversion_rate'] * 100:.1f}%")
    table.add_row("Queue depth", str(data["queue_depth"]))
    table.add_row("Abandonment", f"{data['abandonment_rate'] * 100:.1f}%")
    for zone in data["average_dwell_per_zone"]:
        table.add_row(f"Dwell {zone['zone_id']}", f"{zone['avg_dwell_ms'] / 1000:.1f}s")
    return table


def main(api_url: str = "http://localhost:8000", store_id: str = "STORE_BLR_002") -> None:
    console = Console()
    with Live(console=console, refresh_per_second=2) as live:
        while True:
            live.update(render(metrics(api_url, store_id)))
            time.sleep(3)


if __name__ == "__main__":
    main()

