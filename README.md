# StreamPulse

StreamPulse is a local-first learning project about real-time event processing. It uses synthetic shipment-status events to demonstrate how events can be produced, streamed, processed, aggregated, and observed. The project is intended to explore event time, delayed and duplicate events, retries, and processing failures. It does not use real shipment or customer data.

## What it does

The planned data flow sends synthetic shipment events through Kafka. Apache Flink SQL reads the events, filters and transforms them, and calculates event-time window aggregates. Processed results are written to an observable local sink first, with a durable sink considered later.

A Flask API provides a way to submit demo requests and inspect job status. PostgreSQL stores API job metadata. Celery and RabbitMQ handle separate background work, such as preparing a report; they are not part of the continuous Flink stream-processing path.

## Architecture

```text
Synthetic event generator
          |
          v
Kafka: shipment-events
          |
          v
Apache Flink SQL
  - validate and filter
  - transform events
  - aggregate by event-time window
          |
          v
Observable local sink
          |
          +--> durable sink later

Flask API --------------------> PostgreSQL
     |
     +--> RabbitMQ --> Celery worker
           separate background tasks
```

The initial focus is a working local Kafka-to-Flink SQL pipeline. The API, database, and background-task workflow are separate parts of the planned architecture and can be added as the project grows. Cloud deployment is optional and is outside the initial local build.
