-- Step 2: Flink SQL source table reading JSON events from Kafka.
-- Uses internal Docker listener kafka:29092 (NOT localhost:9092, which is only for the host).
-- Note: event_time is parsed as an ISO-8601 UTC string into TIMESTAMP(3) via json.timestamp-format.standard.

CREATE TABLE shipment_events (
    event_id STRING,
    shipment_id STRING,
    event_type STRING,
    city STRING,
    event_time TIMESTAMP_LTZ(3),
    source STRING,
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'shipment-events',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'streampulse-flink-sql',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601',
    'json.ignore-parse-errors' = 'true'
);
