-- Step 4b: Local observable print sink for windowed city counts.
-- Writes aggregated results to the TaskManager container logs:
--   docker logs -f streampulse-flink-taskmanager

CREATE TABLE city_window_counts_sink (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    city STRING,
    event_count BIGINT
) WITH (
    'connector' = 'print'
);

INSERT INTO city_window_counts_sink
SELECT
    window_start,
    window_end,
    city,
    COUNT(*) AS event_count
FROM TABLE(
    TUMBLE(
        TABLE valid_shipment_events,
        DESCRIPTOR(event_time),
        INTERVAL '5' MINUTES
    )
)
GROUP BY window_start, window_end, city;
