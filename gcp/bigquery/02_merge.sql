-- Idempotent incremental load raw -> refined. Safe to run any number of times.
-- Backfill: set @start_date / @end_date to the range being reprocessed.
MERGE refined.trips t USING (
  SELECT * FROM raw.trips WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id ORDER BY _ingested_at DESC) = 1
) s ON t.trip_id = s.trip_id
WHEN NOT MATCHED THEN INSERT VALUES (s.trip_id, s.booking_id, s.rider_id, s.driver_id,
  s.vehicle_id, s.pickup_zone, s.drop_zone, TIMESTAMP(s.booking_time), s.booking_channel,
  CAST(s.fare_amount AS NUMERIC), s._batch_id);

MERGE refined.vehicles t USING (
  SELECT * FROM raw.vehicles WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY _ingested_at DESC) = 1
) s ON t.vehicle_id = s.vehicle_id
WHEN NOT MATCHED THEN INSERT VALUES (s.vehicle_id, s.vehicle_type, CAST(s.capacity AS INT64),
  s.service_zone, s.active_flag);

MERGE refined.drivers t USING (
  SELECT * FROM raw.drivers WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY driver_id ORDER BY _ingested_at DESC) = 1
) s ON t.driver_id = s.driver_id
WHEN NOT MATCHED THEN INSERT VALUES (s.driver_id, s.driver_type, s.home_zone, s.active_flag);

MERGE refined.incidents t USING (
  SELECT * FROM raw.service_incidents WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY incident_id ORDER BY _ingested_at DESC) = 1
) s ON t.incident_id = s.incident_id
WHEN NOT MATCHED THEN INSERT VALUES (s.incident_id, s.trip_id, TIMESTAMP(s.incident_time),
  s.incident_type, s.severity, s.resolution_status,
  TIMESTAMP(NULLIF(s.resolved_time, '')));

MERGE refined.payments t USING (
  SELECT * FROM (
    SELECT payment_id, REGEXP_REPLACE(trip_id, r'^trp-', 'T') AS trip_id,
      TIMESTAMP(payment_time) AS payment_time, CAST(amount AS NUMERIC) AS amount,
      payment_status, payment_method, transaction_reference FROM raw.payments
    UNION ALL
    SELECT payment_id, trip_id, payment_time, amount, payment_status, payment_method,
      transaction_reference FROM raw.payments_stream)
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY payment_time) = 1
) s ON t.payment_id = s.payment_id
WHEN NOT MATCHED THEN INSERT ROW;

MERGE refined.trip_events t USING (
  SELECT * FROM raw.trip_events_stream
  WHERE DATE(event_time) BETWEEN @start_date AND @end_date
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY publish_time) = 1
) s ON t.event_id = s.event_id AND DATE(t.event_time) BETWEEN @start_date AND @end_date
WHEN NOT MATCHED THEN INSERT ROW;

MERGE refined.gps_events t USING (
  SELECT * FROM raw.gps_events_stream
  WHERE DATE(event_time) BETWEEN @start_date AND @end_date
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY publish_time) = 1
) s ON t.event_id = s.event_id AND DATE(t.event_time) BETWEEN @start_date AND @end_date
WHEN NOT MATCHED THEN INSERT ROW;

-- Deterministic trip-state reconstruction
MERGE refined.trip_state t USING (
  WITH ev AS (SELECT * FROM refined.trip_events),
  latest AS (
    SELECT trip_id, status, event_time FROM ev WHERE TRUE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_id
      ORDER BY event_time DESC, source_sequence DESC, event_id DESC) = 1),
  stages AS (
    SELECT trip_id,
      MIN(IF(status='BOOKED', event_time, NULL)) AS booked_at,
      MIN(IF(status='DRIVER_ASSIGNED', event_time, NULL)) AS assigned_at,
      MIN(IF(status='ARRIVED', event_time, NULL)) AS arrived_at,
      MIN(IF(status='STARTED', event_time, NULL)) AS started_at,
      MIN(IF(status='COMPLETED', event_time, NULL)) AS completed_at,
      MIN(IF(status='CANCELLED', event_time, NULL)) AS cancelled_at
    FROM ev GROUP BY trip_id)
  SELECT p.trip_id, l.status AS current_status, l.event_time AS last_event_time,
    p.booked_at, p.assigned_at, p.arrived_at, p.started_at, p.completed_at, p.cancelled_at,
    CASE WHEN p.cancelled_at IS NULL THEN NULL
         WHEN p.started_at IS NOT NULL THEN 'AFTER_START'
         WHEN p.arrived_at IS NOT NULL THEN 'AFTER_ARRIVAL'
         WHEN p.assigned_at IS NOT NULL THEN 'AFTER_ASSIGNMENT'
         ELSE 'BEFORE_ASSIGNMENT' END AS cancel_stage,
    TIMESTAMP_DIFF(p.arrived_at, p.booked_at, SECOND) AS pickup_wait_sec,
    IF(p.completed_at >= p.started_at, TIMESTAMP_DIFF(p.completed_at, p.started_at, SECOND), NULL)
      AS duration_sec,
    CASE WHEN p.completed_at IS NOT NULL AND p.cancelled_at IS NOT NULL THEN 'COMPLETED_AND_CANCELLED'
         WHEN p.completed_at IS NOT NULL AND p.started_at IS NULL THEN 'COMPLETED_WITHOUT_START'
         WHEN p.completed_at < p.started_at THEN 'COMPLETED_BEFORE_STARTED'
         WHEN p.booked_at IS NULL THEN 'MISSING_BOOKED' ELSE 'OK' END AS sequence_flag
  FROM stages p JOIN latest l USING (trip_id)
) s ON t.trip_id = s.trip_id
WHEN MATCHED THEN UPDATE SET current_status=s.current_status, last_event_time=s.last_event_time,
  booked_at=s.booked_at, assigned_at=s.assigned_at, arrived_at=s.arrived_at,
  started_at=s.started_at, completed_at=s.completed_at, cancelled_at=s.cancelled_at,
  cancel_stage=s.cancel_stage, pickup_wait_sec=s.pickup_wait_sec, duration_sec=s.duration_sec,
  sequence_flag=s.sequence_flag
WHEN NOT MATCHED THEN INSERT ROW;
