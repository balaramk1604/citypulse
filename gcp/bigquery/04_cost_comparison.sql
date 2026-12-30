-- Run each with: bq query --use_legacy_sql=false --dry_run '<query>'  and record bytes processed.
-- A) Broad scan
SELECT vehicle_id, AVG(speed_kmph) FROM refined.gps_events
WHERE event_time IS NOT NULL GROUP BY vehicle_id;

-- B) Partition pruned (one day)
SELECT vehicle_id, AVG(speed_kmph) FROM refined.gps_events
WHERE DATE(event_time) = '2026-12-01' GROUP BY vehicle_id;

-- C) Partition pruned + clustered filter. Dry run does not show cluster pruning:
--    run it and read total_bytes_billed in INFORMATION_SCHEMA.JOBS.
SELECT AVG(speed_kmph) FROM refined.gps_events
WHERE DATE(event_time) = '2026-12-01' AND vehicle_id = 'V0001';
