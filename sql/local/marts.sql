-- Trusted marts. Run inside one transaction, only after the quality gate passes.
-- rider_id / driver_id are pseudonymised: {salt} is injected at run time.
CREATE OR REPLACE TABLE mart.fact_trip AS
SELECT t.trip_id, sha256('{salt}' || t.rider_id) AS rider_key,
  sha256('{salt}' || t.driver_id) AS driver_key, t.vehicle_id, v.vehicle_type, v.service_zone,
  t.pickup_zone, t.drop_zone, t.booking_channel,
  CAST(t.booking_time AS DATE) AS booking_date, t.booking_time,
  s.current_status, s.cancel_stage, s.pickup_wait_sec, s.duration_sec,
  s.started_at, s.completed_at
FROM refined.trips t
JOIN refined.trip_state s USING (trip_id)
LEFT JOIN refined.vehicles v USING (vehicle_id)
WHERE s.sequence_flag = 'OK';

CREATE OR REPLACE TABLE mart.revenue_daily_zone AS
SELECT business_date, pickup_zone,
  COUNT(*) FILTER (WHERE expected > 0) AS billable_trips,
  ROUND(SUM(expected), 2) AS expected_amount, ROUND(SUM(net_paid), 2) AS net_revenue,
  COUNT(*) FILTER (WHERE recon_status = 'PAID') AS paid,
  COUNT(*) FILTER (WHERE recon_status = 'UNPAID') AS unpaid,
  COUNT(*) FILTER (WHERE recon_status = 'PARTIALLY_PAID') AS partially_paid,
  COUNT(*) FILTER (WHERE recon_status = 'OVERPAID') AS overpaid,
  SUM(duplicate_count) AS duplicate_payments
FROM refined.payment_reconciliation
WHERE recon_status <> 'ORPHAN' AND sequence_flag = 'OK'
GROUP BY business_date, pickup_zone;

-- Event-time demand. Recomputed from refined data, so late events are corrected on every run.
CREATE OR REPLACE TABLE mart.demand_5min AS
SELECT t.pickup_zone, time_bucket(INTERVAL 5 MINUTE, e.event_time) AS window_start,
  COUNT(DISTINCT e.trip_id) AS bookings
FROM refined.trip_events e JOIN refined.trips t USING (trip_id)
WHERE e.status = 'BOOKED'
GROUP BY 1, 2;
