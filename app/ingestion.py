from __future__ import annotations

from pydantic import ValidationError

from app.models import EventError, IngestResponse, StoreEvent
from app.storage import connect, insert_event


def ingest_batch(payload: object) -> IngestResponse:
    if not isinstance(payload, dict):
        return IngestResponse(
            accepted=0,
            duplicates=0,
            rejected=1,
            errors=[EventError(index=-1, error="request body must be an object with an events list")],
        )
    raw_events = payload.get("events")
    if not isinstance(raw_events, list):
        return IngestResponse(
            accepted=0,
            duplicates=0,
            rejected=1,
            errors=[EventError(index=-1, error="events must be a list")],
        )
    if not 1 <= len(raw_events) <= 500:
        return IngestResponse(
            accepted=0,
            duplicates=0,
            rejected=1,
            errors=[EventError(index=-1, error="batch size must be between 1 and 500")],
        )

    accepted = 0
    duplicates = 0
    errors: list[EventError] = []
    seen_in_batch: set[str] = set()

    with connect() as conn:
        for index, raw_event in enumerate(raw_events):
            try:
                event = StoreEvent.model_validate(raw_event)
            except ValidationError as exc:
                errors.append(
                    EventError(
                        index=index,
                        event_id=raw_event.get("event_id") if isinstance(raw_event, dict) else None,
                        error="; ".join(
                            f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}"
                            for err in exc.errors()
                        ),
                    )
                )
                continue
            if event.event_id in seen_in_batch:
                duplicates += 1
                continue
            seen_in_batch.add(event.event_id)
            try:
                inserted = insert_event(conn, event)
            except Exception as exc:
                errors.append(EventError(index=index, event_id=event.event_id, error=str(exc)))
                continue
            if inserted:
                accepted += 1
            else:
                duplicates += 1

    return IngestResponse(
        accepted=accepted,
        duplicates=duplicates,
        rejected=len(errors),
        errors=errors,
    )


def event_count(payload: object) -> int:
    if not isinstance(payload, dict):
        return 0
    events = payload.get("events")
    return len(events) if isinstance(events, list) else 0
