-- Idempotent upsert of trip lifecycle for the trips listed in temp table "affected".
-- State is recomputed from ALL events of a trip, so a stale event can never overwrite a newer one.
INSERT OR REPLACE INTO refined.trip_state
WITH ev AS (
  SELECT e.* FROM refined.trip_events e WHERE e.trip_id IN (SELECT trip_id FROM affected)
),
latest AS (  -- deterministic order: event_time, then source_sequence, then event_id
  SELECT trip_id, status, event_time,
         ROW_NUMBER() OVER (PARTITION BY trip_id
           ORDER BY event_time DESC, source_sequence DESC, event_id DESC) AS rn
  FROM ev
),
stages AS (
  SELECT trip_id,
    MIN(event_time) FILTER (WHERE status = 'BOOKED')          AS booked_at,
    MIN(event_time) FILTER (WHERE status = 'DRIVER_ASSIGNED') AS assigned_at,
    MIN(event_time) FILTER (WHERE status = 'ARRIVED')         AS arrived_at,
    MIN(event_time) FILTER (WHERE status = 'STARTED')         AS started_at,
    MIN(event_time) FILTER (WHERE status = 'COMPLETED')       AS completed_at,
    MIN(event_time) FILTER (WHERE status = 'CANCELLED')       AS cancelled_at
  FROM ev GROUP BY trip_id
)
SELECT p.trip_id, l.status, l.event_time,
  p.booked_at, p.assigned_at, p.arrived_at, p.started_at, p.completed_at, p.cancelled_at,
  CASE WHEN p.cancelled_at IS NULL THEN NULL
       WHEN p.started_at IS NOT NULL THEN 'AFTER_START'
       WHEN p.arrived_at IS NOT NULL THEN 'AFTER_ARRIVAL'
       WHEN p.assigned_at IS NOT NULL THEN 'AFTER_ASSIGNMENT'
       ELSE 'BEFORE_ASSIGNMENT' END,
  date_diff('second', p.booked_at, p.arrived_at),
  CASE WHEN p.completed_at >= p.started_at THEN date_diff('second', p.started_at, p.completed_at) END,
  CASE WHEN p.completed_at IS NOT NULL AND p.cancelled_at IS NOT NULL THEN 'COMPLETED_AND_CANCELLED'
       WHEN p.completed_at IS NOT NULL AND p.started_at IS NULL THEN 'COMPLETED_WITHOUT_START'
       WHEN p.completed_at < p.started_at THEN 'COMPLETED_BEFORE_STARTED'
       WHEN p.booked_at IS NULL THEN 'MISSING_BOOKED'
       ELSE 'OK' END
FROM stages p JOIN latest l ON l.trip_id = p.trip_id AND l.rn = 1;
