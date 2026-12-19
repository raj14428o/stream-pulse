"""Unit tests for Kafka producer configuration, serialization, and delivery handling."""

from __future__ import annotations

import json
import unittest
from unittest.mock import MagicMock

from producer.kafka_producer import (
    build_producer_config,
    publish_events,
    serialize_and_validate_event,
)
from producer.schema import EventValidationError


class TestKafkaProducer(unittest.TestCase):
    """Tests for Kafka producer helpers without requiring a live broker."""

    def setUp(self) -> None:
        self.valid_event = {
            "event_id": "evt-000001",
            "shipment_id": "shp-1001",
            "event_type": "IN_TRANSIT",
            "city": "Gurugram",
            "event_time": "2026-12-18T10:30:00Z",
            "source": "synthetic-generator",
        }

    def test_build_producer_config_defaults(self) -> None:
        cfg = build_producer_config("localhost:9092", retries=3, message_timeout_ms=10000)
        self.assertEqual(cfg["bootstrap.servers"], "localhost:9092")
        self.assertEqual(cfg["acks"], "all")
        self.assertTrue(cfg["enable.idempotence"])
        self.assertEqual(cfg["retries"], 3)
        self.assertEqual(cfg["message.timeout.ms"], 10000)

    def test_build_producer_config_rejects_negative_retries(self) -> None:
        with self.assertRaises(ValueError):
            build_producer_config("localhost:9092", retries=-1)

    def test_serialize_and_validate_event(self) -> None:
        encoded = serialize_and_validate_event(self.valid_event)
        self.assertIsInstance(encoded, bytes)
        self.assertEqual(json.loads(encoded.decode("utf-8")), self.valid_event)

    def test_serialize_invalid_event_raises(self) -> None:
        bad = dict(self.valid_event)
        bad["event_type"] = "INVALID_TYPE"
        with self.assertRaises(EventValidationError):
            serialize_and_validate_event(bad)

    def test_publish_events_counts_delivered(self) -> None:
        mock_producer = MagicMock()
        mock_msg = MagicMock()
        mock_msg.topic.return_value = "shipment-events"
        mock_msg.partition.return_value = 0
        mock_msg.offset.return_value = 12
        mock_msg.key.return_value = b"shp-1001"

        def fake_produce(topic, key, value, on_delivery):
            on_delivery(None, mock_msg)

        mock_producer.produce.side_effect = fake_produce
        mock_producer.flush.return_value = 0

        summary = publish_events([self.valid_event], mock_producer, topic="shipment-events")
        self.assertEqual(summary, {"delivered": 1, "failed": 0})
        mock_producer.flush.assert_called_once()

    def test_publish_events_counts_delivery_error_and_flush_timeout(self) -> None:
        mock_producer = MagicMock()

        def fake_produce(topic, key, value, on_delivery):
            on_delivery("Broker unavailable", None)

        mock_producer.produce.side_effect = fake_produce
        mock_producer.flush.return_value = 1

        summary = publish_events([self.valid_event], mock_producer, topic="shipment-events")
        self.assertEqual(summary, {"delivered": 0, "failed": 2})


if __name__ == "__main__":
    unittest.main()
