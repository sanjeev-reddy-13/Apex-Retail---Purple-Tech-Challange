from __future__ import annotations

import csv
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from app.models import StoreEvent


DEFAULT_DB = Path(os.getenv("STORE_INTEL_DB", "data/store_intelligence.db"))
POS_CSV_PATH = Path(os.getenv("POS_CSV_PATH", "data/pos_transactions.csv"))
STORE_LAYOUT_PATH = Path(os.getenv("STORE_LAYOUT_PATH", "data/store_layout.json"))


class StorageUnavailable(RuntimeError):
    pass


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_dt(value: str) -> datetime:
    if value.endswith("Z"):
        value = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def serialize_dt(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_pos_datetime(row: dict[str, str]) -> datetime:
    timestamp = row.get("timestamp")
    if timestamp:
        return parse_dt(timestamp)

    order_date = row.get("order_date")
    order_time = row.get("order_time")
    if not order_date or not order_time:
        raise ValueError("POS row must include timestamp or order_date/order_time")

    parsed = datetime.strptime(f"{order_date} {order_time}", "%d-%m-%Y %H:%M:%S")
    return parsed.replace(tzinfo=timezone.utc)


def _pos_transaction_id(row: dict[str, str]) -> str:
    return row.get("transaction_id") or row.get("order_id") or ""


def _pos_amount(row: dict[str, str]) -> float:
    return float(row.get("basket_value_inr") or row.get("total_amount") or 0)


def db_path() -> Path:
    return Path(os.getenv("STORE_INTEL_DB", str(DEFAULT_DB)))


@contextmanager
def connect() -> Iterator[sqlite3.Connection]:
    path = db_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        yield conn
        conn.commit()
    except sqlite3.Error as exc:
        raise StorageUnavailable("database unavailable") from exc
    finally:
        try:
            conn.close()  # type: ignore[name-defined]
        except Exception:
            pass


def init_db() -> None:
    with connect() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS events (
                event_id TEXT PRIMARY KEY,
                store_id TEXT NOT NULL,
                camera_id TEXT NOT NULL,
                visitor_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                zone_id TEXT,
                dwell_ms INTEGER,
                is_staff INTEGER NOT NULL,
                confidence REAL NOT NULL,
                metadata TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_events_store_time
            ON events(store_id, timestamp)
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_events_store_visitor
            ON events(store_id, visitor_id)
            """
        )


def insert_event(conn: sqlite3.Connection, event: StoreEvent) -> bool:
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO events (
            event_id, store_id, camera_id, visitor_id, event_type, timestamp,
            zone_id, dwell_ms, is_staff, confidence, metadata
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            event.event_id,
            event.store_id,
            event.camera_id,
            event.visitor_id,
            event.event_type.value,
            serialize_dt(event.timestamp),
            event.zone_id,
            event.dwell_ms,
            int(event.is_staff),
            event.confidence,
            json.dumps(event.metadata, sort_keys=True),
        ),
    )
    return cursor.rowcount == 1


def fetch_events(store_id: str) -> list[sqlite3.Row]:
    with connect() as conn:
        return list(
            conn.execute(
                """
                SELECT * FROM events
                WHERE store_id = ?
                ORDER BY timestamp ASC
                """,
                (store_id,),
            )
        )


def fetch_all_store_last_seen() -> dict[str, datetime | None]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT store_id, MAX(timestamp) AS last_seen FROM events GROUP BY store_id"
        ).fetchall()
    return {row["store_id"]: parse_dt(row["last_seen"]) if row["last_seen"] else None for row in rows}


def load_pos_transactions(path: Path | None = None) -> list[dict[str, object]]:
    pos_path = path or Path(os.getenv("POS_CSV_PATH", str(POS_CSV_PATH)))
    if not pos_path.exists():
        return []
    with pos_path.open(newline="", encoding="utf-8") as handle:
        transactions: list[dict[str, object]] = []
        for row in csv.DictReader(handle):
            transactions.append(
                {
                    "store_id": row["store_id"],
                    "transaction_id": _pos_transaction_id(row),
                    "timestamp": _parse_pos_datetime(row),
                    "basket_value_inr": _pos_amount(row),
                }
            )
        return transactions


def load_store_layout(path: Path | None = None) -> dict[str, object]:
    layout_path = path or Path(os.getenv("STORE_LAYOUT_PATH", str(STORE_LAYOUT_PATH)))
    if not layout_path.exists():
        return {"stores": {}}
    with layout_path.open(encoding="utf-8") as handle:
        return json.load(handle)
