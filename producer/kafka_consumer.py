"""Simple Kafka consumer to verify events published to shipment-events."""

from __future__ import annotations

import argparse
import logging
import os
import sys

from confluent_kafka import Consumer, KafkaException

from producer.generate_events import configure_logging
from producer.schema import EventValidationError, validate_event_json

LOGGER = logging.getLogger("streampulse.consumer.kafka")

DEFAULT_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "shipment-events")


def consume_events(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    max_messages: int,
    idle_timeout_s: float = 5.0,
) -> int:
    """Consume and validate up to ``max_messages`` events from Kafka."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )

    consumed = 0
    invalid = 0
    empty_polls = 0
    max_empty_polls = 3

    try:
        consumer.subscribe([topic])
        LOGGER.info(
            "Subscribed | topic=%s | group_id=%s | bootstrap=%s",
            topic,
            group_id,
            bootstrap_servers,
        )

        while consumed < max_messages and empty_polls < max_empty_polls:
            msg = consumer.poll(timeout=idle_timeout_s)
            if msg is None:
                empty_polls += 1
                continue

            if msg.error():
                LOGGER.error("Consumer error: %s", msg.error())
                continue

            empty_polls = 0
            raw_value = msg.value().decode("utf-8") if msg.value() else ""
            try:
                event = validate_event_json(raw_value)
                consumed += 1
                LOGGER.info(
                    "Consumed [%d] | partition=%d | offset=%d | event_id=%s | shipment_id=%s | event_type=%s | city=%s | event_time=%s",
                    consumed,
                    msg.partition(),
                    msg.offset(),
                    event["event_id"],
                    event["shipment_id"],
                    event["event_type"],
                    event["city"],
                    event["event_time"],
                )
            except EventValidationError as exc:
                invalid += 1
                LOGGER.warning(
                    "Invalid message | partition=%d | offset=%d | error=%s",
                    msg.partition(),
                    msg.offset(),
                    exc,
                )

        LOGGER.info(
            "Consume summary | topic=%s | valid=%d | invalid=%d",
            topic,
            consumed,
            invalid,
        )
        return 0 if invalid == 0 else 1
    except KafkaException as exc:
        LOGGER.error("Kafka consumer failed: %s", exc)
        return 1
    finally:
        consumer.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the verification consumer."""
    parser = argparse.ArgumentParser(
        description="Consume and validate shipment events from Kafka."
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
        "--group-id",
        default="streampulse-verify-consumer",
        help="Kafka consumer group ID (default: streampulse-verify-consumer).",
    )
    parser.add_argument(
        "-n",
        "--max-messages",
        type=int,
        default=10,
        help="Maximum valid messages to read before exiting (default: 10).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for the Kafka verification consumer."""
    args = parse_args(argv)
    configure_logging(args.log_level)
    return consume_events(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        max_messages=args.max_messages,
    )


if __name__ == "__main__":
    sys.exit(main())
