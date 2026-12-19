"""Unit tests for shipment event schema validation and synthetic event generation."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from producer.generate_events import generate_event, generate_events, main
from producer.schema import (
    VALID_EVENT_TYPES,
    EventValidationError,
    validate_event_dict,
    validate_event_json,
)


class TestEventSchema(unittest.TestCase):
    """Tests for ShipmentEvent schema and JSON validation."""

    def setUp(self) -> None:
        self.valid_payload = {
            "event_id": "evt-000001",
            "shipment_id": "shp-1001",
            "event_type": "OUT_FOR_DELIVERY",
            "city": "Gurugram",
            "event_time": "2026-12-18T10:30:00Z",
            "source": "synthetic-generator",
        }

    def test_valid_event_passes(self) -> None:
        validated = validate_event_dict(self.valid_payload)
        self.assertEqual(validated, self.valid_payload)

    def test_valid_json_passes(self) -> None:
        raw = json.dumps(self.valid_payload)
        validated = validate_event_json(raw)
        self.assertEqual(validated["event_id"], "evt-000001")

    def test_missing_required_field_raises(self) -> None:
        incomplete = dict(self.valid_payload)
        del incomplete["city"]
        with self.assertRaises(EventValidationError):
            validate_event_dict(incomplete)

    def test_invalid_event_type_raises(self) -> None:
        bad = dict(self.valid_payload)
        bad["event_type"] = "LOST_IN_SPACE"
        with self.assertRaises(EventValidationError):
            validate_event_dict(bad)

    def test_non_utc_timestamp_raises(self) -> None:
        bad = dict(self.valid_payload)
        bad["event_time"] = "2026-12-18T10:30:00+05:30"
        with self.assertRaises(EventValidationError):
            validate_event_dict(bad)

    def test_malformed_json_raises(self) -> None:
        with self.assertRaises(EventValidationError):
            validate_event_json("{not valid json")


class TestEventGenerator(unittest.TestCase):
    """Tests for the synthetic event generator."""

    def test_generate_fixed_count_and_unique_ids(self) -> None:
        events = generate_events(count=25, seed=42)
        self.assertEqual(len(events), 25)
        event_ids = {event["event_id"] for event in events}
        self.assertEqual(len(event_ids), 25)
        for event in events:
            validate_event_dict(event)

    def test_all_event_types_supported(self) -> None:
        expected = {
            "CREATED",
            "PICKED_UP",
            "IN_TRANSIT",
            "OUT_FOR_DELIVERY",
            "DELIVERED",
            "DELIVERY_FAILED",
        }
        self.assertEqual(VALID_EVENT_TYPES, expected)
        for event_type in expected:
            event = generate_event(event_type=event_type)
            self.assertEqual(event.event_type, event_type)

    def test_invalid_count_raises(self) -> None:
        with self.assertRaises(ValueError):
            generate_events(count=0)

    def test_cli_saves_valid_json_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            out_file = Path(tmp_dir) / "events.json"
            exit_code = main(["--count", "5", "--seed", "7", "--output", str(out_file)])
            self.assertEqual(exit_code, 0)
            loaded = json.loads(out_file.read_text(encoding="utf-8"))
            self.assertEqual(len(loaded), 5)
            for item in loaded:
                validate_event_dict(item)


if __name__ == "__main__":
    unittest.main()
