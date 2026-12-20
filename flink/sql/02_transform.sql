-- Step 3: Filter and transform valid shipment events.
-- A VIEW in Flink SQL does not store data; it defines a reusable transformation
-- that runs continuously whenever a query reads from it.

CREATE VIEW valid_shipment_events AS
SELECT
    event_id,
    shipment_id,
    UPPER(event_type) AS event_type,
    city,
    event_time,
    source
FROM shipment_events
WHERE shipment_id IS NOT NULL
  AND event_type IN (
      'CREATED',
      'PICKED_UP',
      'IN_TRANSIT',
      'OUT_FOR_DELIVERY',
      'DELIVERED',
      'DELIVERY_FAILED'
  )
  AND city IS NOT NULL;
