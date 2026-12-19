"""Kafka producer for publishing validated synthetic shipment events."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from typing import Any

from confluent_kafka import KafkaException, Producer

from producer.generate_events import configure_logging, generate_events
from producer.schema import EventValidationError, validate_event_json

LOGGER = logging.getLogger("streampulse.producer.kafka")

DEFAULT_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "shipment-events")


def build_producer_config(
    bootstrap_servers: str,
    retries: int = 3,
    retry_backoff_ms: int = 500,
    message_timeout_ms: int = 10000,
) -> dict[str, Any]:
    """Return Kafka producer settings with acknowledgements and bounded retries."""
    if retries < 0:
        raise ValueError(f"retries must be non-negative, got {retries}")
    if message_timeout_ms <= 0:
        raise ValueError(f"message_timeout_ms must be positive, got {message_timeout_ms}")

    return {
        "bootstrap.servers": bootstrap_servers,
        "acks": "all",
        "enable.idempotence": True,
        "retries": retries,
        "retry.backoff.ms": retry_backoff_ms,
        "message.timeout.ms": message_timeout_ms,
        "socket.timeout.ms": 5000,
    }


def serialize_and_validate_event(event: dict[str, str]) -> bytes:
    """Validate an event dict against the schema and encode it as UTF-8 JSON bytes."""
    raw_json = json.dumps(event)
    validate_event_json(raw_json)
    return raw_json.encode("utf-8")


def publish_events(
    events: list[dict[str, str]],
    producer: Producer,
    topic: str = DEFAULT_TOPIC,
    flush_timeout_s: float = 15.0,
) -> dict[str, int]:
    """Publish validated events to Kafka and wait for broker acknowledgements.

    Returns a summary dict with ``delivered`` and ``failed`` counts.
    """
    delivered = 0
    failed = 0

    def _on_delivery(err: Any, msg: Any) -> None:
        nonlocal delivered, failed
        if err is not None:
            failed += 1
            LOGGER.error(
                "Delivery failed | topic=%s | error=%s",
                topic,
                err,
            )
            return

        delivered += 1
        LOGGER.info(
            "Delivered | topic=%s | partition=%s | offset=%s | key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key().decode("utf-8") if msg.key() else None,
        )

    for event in events:
        payload_bytes = serialize_and_validate_event(event)
        key_bytes = event["shipment_id"].encode("utf-8")

        try:
            producer.produce(
                topic=topic,
                key=key_bytes,
                value=payload_bytes,
                on_delivery=_on_delivery,
            )
            # Poll briefly so completed delivery callbacks fire during large batches.
            producer.poll(0)
        except (BufferError, KafkaException) as exc:
            failed += 1
            LOGGER.error(
                "Failed to enqueue event | event_id=%s | error=%s",
                event.get("event_id"),
                exc,
            )

    remaining = producer.flush(timeout=flush_timeout_s)
    if remaining > 0:
        failed += remaining
        LOGGER.error(
            "Flush timed out with %d undelivered message(s); broker may be unavailable",
            remaining,
        )

    LOGGER.info(
        "Publish summary | topic=%s | delivered=%d | failed=%d",
        topic,
        delivered,
        failed,
    )
    return {"delivered": delivered, "failed": failed}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the Kafka producer."""
    parser = argparse.ArgumentParser(
        description="Generate and publish validated synthetic shipment events to Kafka."
    )
    parser.add_argument(
        "-n",
        "--count",
        type=int,
        default=5,
        help="Number of synthetic events to generate and publish (default: 5).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=DEFAULT_BOOTSTRAP_SERVERS,
        help=f"Kafka bootstrap servers (default: {DEFAULT_BOOTSTRAP_SERVERS}).",
    )
    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
        help=f"Kafka topic name (default: {DEFAULT_TOPIC}).",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Bounded retry count for transient broker errors (default: 3).",
    )
    parser.add_argument(
        "--message-timeout-ms",
        type=int,
        default=10000,
        help="Per-message delivery timeout in milliseconds (default: 10000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for reproducible events.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for publishing synthetic shipment events to Kafka."""
    args = parse_args(argv)
    configure_logging(args.log_level)

    try:
        events = generate_events(count=args.count, seed=args.seed)
        config = build_producer_config(
            bootstrap_servers=args.bootstrap_servers,
            retries=args.retries,
            message_timeout_ms=args.message_timeout_ms,
        )
        producer = Producer(config)
        summary = publish_events(
            events=events,
            producer=producer,
            topic=args.topic,
            flush_timeout_s=(args.message_timeout_ms / 1000.0) + 5.0,
        )
        return 0 if summary["failed"] == 0 else 1
    except (ValueError, EventValidationError) as exc:
        LOGGER.error("Producer validation/configuration error: %s", exc)
        return 1
    except KafkaException as exc:
        LOGGER.error("Kafka error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
