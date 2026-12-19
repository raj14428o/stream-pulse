"""Synthetic shipment-status event generator for StreamPulse."""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from producer.schema import (
    EventType,
    EventValidationError,
    ShipmentEvent,
    validate_event_json,
)

LOGGER = logging.getLogger("streampulse.producer.generator")

DEFAULT_CITIES = (
    "Gurugram",
    "Bengaluru",
    "Mumbai",
    "Delhi",
    "Hyderabad",
    "Pune",
    "Chennai",
    "Kolkata",
)

EVENT_TYPE_SEQUENCE = tuple(e.value for e in EventType)


def configure_logging(level: str = "INFO") -> None:
    """Configure basic structured-style console logging."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def format_utc_timestamp(dt: datetime) -> str:
    """Format a timezone-aware datetime as an ISO-8601 UTC string with 'Z' suffix."""
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_event(
    shipment_id: str | None = None,
    event_type: str | None = None,
    city: str | None = None,
    event_time: datetime | None = None,
    rng: random.Random | None = None,
) -> ShipmentEvent:
    """Create and validate a single synthetic shipment event."""
    rand = rng or random

    chosen_event_id = f"evt-{uuid.uuid4().hex[:12]}"
    chosen_shipment_id = shipment_id or f"shp-{rand.randint(1000, 1050)}"
    chosen_event_type = event_type or rand.choice(EVENT_TYPE_SEQUENCE)
    chosen_city = city or rand.choice(DEFAULT_CITIES)
    chosen_time = event_time or datetime.now(timezone.utc)

    event = ShipmentEvent(
        event_id=chosen_event_id,
        shipment_id=chosen_shipment_id,
        event_type=chosen_event_type,
        city=chosen_city,
        event_time=format_utc_timestamp(chosen_time),
        source="synthetic-generator",
    )

    # Validate serialized JSON immediately so invalid payloads never leave the generator.
    validate_event_json(event.to_json())
    return event


def generate_events(
    count: int,
    seed: int | None = None,
    base_time: datetime | None = None,
) -> list[dict[str, str]]:
    """Generate a fixed number of validated synthetic shipment events."""
    if count <= 0:
        raise ValueError(f"count must be a positive integer, got {count}")

    rng = random.Random(seed)
    start_time = base_time or datetime.now(timezone.utc)
    events: list[dict[str, str]] = []

    for index in range(count):
        # Advance event_time slightly per event so timestamps are realistic and ordered.
        event_dt = start_time + timedelta(seconds=index * rng.randint(1, 15))
        event = generate_event(event_time=event_dt, rng=rng)
        events.append(event.to_dict())

    LOGGER.info("Generated and validated %d synthetic shipment events", len(events))
    return events


def save_events_json(events: list[dict[str, str]], output_path: Path) -> None:
    """Write generated events to a JSON file safely."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(events, indent=2)
    output_path.write_text(payload + "\n", encoding="utf-8")
    LOGGER.info("Saved %d events to %s", len(events), output_path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the synthetic event generator."""
    parser = argparse.ArgumentParser(
        description="Generate validated synthetic shipment-status events as JSON."
    )
    parser.add_argument(
        "-n",
        "--count",
        type=int,
        default=10,
        help="Number of synthetic events to generate (default: 10).",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Optional path to save generated events as a JSON file.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible shipment/city/type selection.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for generating and displaying/saving synthetic events."""
    args = parse_args(argv)
    configure_logging(args.log_level)

    try:
        events = generate_events(count=args.count, seed=args.seed)
        if args.output is not None:
            save_events_json(events, args.output)
        print(json.dumps(events, indent=2))
        return 0
    except (ValueError, EventValidationError) as exc:
        LOGGER.error("Event generation failed validation: %s", exc)
        return 1
    except OSError as exc:
        LOGGER.error("Failed to write output file: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
