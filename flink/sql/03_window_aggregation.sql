-- Step 4a: Five-minute event-time tumbling window aggregation by city.
-- Uses the WATERMARK defined on shipment_events.event_time (10s allowed lateness).
-- Tip: Change INTERVAL '5' MINUTES to INTERVAL '1' MINUTE for faster local testing.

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
