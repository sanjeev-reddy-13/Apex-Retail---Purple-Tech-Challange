from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EventType(StrEnum):
    ENTRY = "ENTRY"
    EXIT = "EXIT"
    ZONE_ENTER = "ZONE_ENTER"
    ZONE_EXIT = "ZONE_EXIT"
    ZONE_DWELL = "ZONE_DWELL"
    BILLING_QUEUE_JOIN = "BILLING_QUEUE_JOIN"
    BILLING_QUEUE_ABANDON = "BILLING_QUEUE_ABANDON"
    REENTRY = "REENTRY"


class Severity(StrEnum):
    INFO = "INFO"
    WARN = "WARN"
    CRITICAL = "CRITICAL"


class StoreEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=8, max_length=80)
    store_id: str = Field(min_length=3, max_length=80)
    camera_id: str = Field(min_length=3, max_length=80)
    visitor_id: str = Field(min_length=3, max_length=80)
    event_type: EventType
    timestamp: datetime
    zone_id: str | None = Field(default=None, max_length=80)
    dwell_ms: int | None = Field(default=None, ge=0)
    is_staff: bool = False
    confidence: float = Field(ge=0.0, le=1.0)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("zone_id")
    @classmethod
    def zone_required_for_zone_events(cls, value: str | None, info: Any) -> str | None:
        event_type = info.data.get("event_type")
        zone_events = {
            EventType.ZONE_ENTER,
            EventType.ZONE_EXIT,
            EventType.ZONE_DWELL,
            EventType.BILLING_QUEUE_JOIN,
            EventType.BILLING_QUEUE_ABANDON,
        }
        if event_type in zone_events and not value:
            raise ValueError("zone_id is required for zone and billing events")
        return value

    @field_validator("event_id")
    @classmethod
    def event_id_must_be_uuid_v4(cls, value: str) -> str:
        try:
            parsed = UUID(value)
        except ValueError as exc:
            raise ValueError("event_id must be a UUID") from exc
        if parsed.version != 4:
            raise ValueError("event_id must be UUID-v4")
        return value


class IngestRequest(BaseModel):
    events: list[StoreEvent] = Field(min_length=1, max_length=500)


class EventError(BaseModel):
    index: int
    event_id: str | None = None
    error: str


class IngestResponse(BaseModel):
    accepted: int
    duplicates: int
    rejected: int
    errors: list[EventError]


class ZoneDwell(BaseModel):
    zone_id: str
    avg_dwell_ms: float


class MetricsResponse(BaseModel):
    store_id: str
    date: str
    unique_visitors: int
    purchases: int
    converted_visitors: int
    conversion_rate: float
    average_dwell_per_zone: list[ZoneDwell]
    queue_depth: int
    abandonment_rate: float


class FunnelStep(BaseModel):
    step: Literal["ENTRY", "ZONE_VISIT", "BILLING_QUEUE", "PURCHASE"]
    count: int
    dropoff_pct: float


class FunnelResponse(BaseModel):
    store_id: str
    steps: list[FunnelStep]


class HeatmapZone(BaseModel):
    zone_id: str
    visit_frequency: int
    average_dwell_ms: float
    normalized_score: int


class HeatmapResponse(BaseModel):
    store_id: str
    zones: list[HeatmapZone]
    data_confidence: Literal["LOW", "OK"]


class Anomaly(BaseModel):
    type: str
    severity: Severity
    message: str
    suggested_action: str


class AnomalyResponse(BaseModel):
    store_id: str
    anomalies: list[Anomaly]


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    stores: dict[str, datetime | None]
    warnings: list[str]
