"""Shipment event schema definition and validation utilities."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class EventType(str, Enum):
    """Supported synthetic shipment-status event types."""

    CREATED = "CREATED"
    PICKED_UP = "PICKED_UP"
    IN_TRANSIT = "IN_TRANSIT"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    DELIVERY_FAILED = "DELIVERY_FAILED"


VALID_EVENT_TYPES = frozenset(e.value for e in EventType)

REQUIRED_FIELDS = (
    "event_id",
    "shipment_id",
    "event_type",
    "city",
    "event_time",
    "source",
)


class EventValidationError(ValueError):
    """Raised when a shipment event fails schema or JSON validation."""


@dataclass(frozen=True)
class ShipmentEvent:
    """Canonical synthetic shipment-status event."""

    event_id: str
    shipment_id: str
    event_type: str
    city: str
    event_time: str
    source: str = "synthetic-generator"

    def to_dict(self) -> dict[str, str]:
        """Return the event as a plain dictionary."""
        return asdict(self)

    def to_json(self) -> str:
        """Serialize the event to a validated JSON string."""
        payload = self.to_dict()
        validate_event_dict(payload)
        return json.dumps(payload)


def validate_iso8601_utc(timestamp: str) -> datetime:
    """Validate that a timestamp string is ISO-8601 UTC (ending in 'Z' or '+00:00')."""
    if not isinstance(timestamp, str) or not timestamp.strip():
        raise EventValidationError("event_time must be a non-empty string")

    if not (timestamp.endswith("Z") or timestamp.endswith("+00:00")):
        raise EventValidationError(
            f"event_time must be in UTC ('Z' or '+00:00' suffix), got: {timestamp!r}"
        )

    normalized = timestamp[:-1] + "+00:00" if timestamp.endswith("Z") else timestamp
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise EventValidationError(
            f"event_time is not a valid ISO-8601 timestamp: {timestamp!r}"
        ) from exc

    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise EventValidationError(f"event_time must have UTC offset, got: {timestamp!r}")

    return parsed


def validate_event_dict(data: dict[str, Any]) -> dict[str, str]:
    """Validate a shipment event dictionary against the canonical schema."""
    if not isinstance(data, dict):
        raise EventValidationError("Event payload must be a JSON object")

    missing = [field for field in REQUIRED_FIELDS if field not in data]
    if missing:
        raise EventValidationError(f"Missing required field(s): {', '.join(missing)}")

    for field in REQUIRED_FIELDS:
        value = data[field]
        if not isinstance(value, str) or not value.strip():
            raise EventValidationError(f"Field {field!r} must be a non-empty string")

    if data["event_type"] not in VALID_EVENT_TYPES:
        allowed = ", ".join(sorted(VALID_EVENT_TYPES))
        raise EventValidationError(
            f"Invalid event_type {data['event_type']!r}; expected one of: {allowed}"
        )

    validate_iso8601_utc(data["event_time"])

    return {field: data[field] for field in REQUIRED_FIELDS}


def validate_event_json(raw_json: str) -> dict[str, str]:
    """Parse a JSON string and validate it as a shipment event."""
    if not isinstance(raw_json, str):
        raise EventValidationError("JSON payload must be a string")

    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise EventValidationError(f"Malformed JSON: {exc.msg}") from exc

    return validate_event_dict(parsed)
