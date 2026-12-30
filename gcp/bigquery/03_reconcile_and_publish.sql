-- Reconciliation -> quality gate (ASSERT stops the script) -> atomic mart publish.
-- @salt comes from Secret Manager.
CREATE OR REPLACE TABLE refined.payment_reconciliation CLUSTER BY pickup_zone, trip_id AS
WITH dedup AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY trip_id, transaction_reference, amount, payment_status
    ORDER BY payment_time, payment_id) AS rn FROM refined.payments),
paid AS (
  SELECT trip_id, MIN(DATE(payment_time)) AS first_payment_date,
    SUM(CASE WHEN rn=1 AND payment_status='CAPTURED' THEN amount
             WHEN rn=1 AND payment_status='REFUNDED' THEN -amount ELSE 0 END) AS net_paid,
    COUNTIF(rn > 1) AS duplicate_count
  FROM dedup GROUP BY trip_id),
billable AS (
  SELECT t.trip_id, t.pickup_zone, DATE(COALESCE(s.completed_at, t.booking_time)) AS business_date,
    IF(s.current_status='COMPLETED', t.fare_amount, 0) AS expected,
    COALESCE(s.sequence_flag, 'NO_EVENTS') AS sequence_flag
  FROM refined.trips t LEFT JOIN refined.trip_state s USING (trip_id))
SELECT b.*, COALESCE(p.net_paid, 0) AS net_paid, COALESCE(p.duplicate_count, 0) AS duplicate_count,
  CASE WHEN b.expected=0 AND COALESCE(p.net_paid,0)=0 THEN 'NOT_BILLABLE'
       WHEN COALESCE(p.net_paid,0)=0 THEN 'UNPAID'
       WHEN p.net_paid < b.expected - 0.01 THEN 'PARTIALLY_PAID'
       WHEN p.net_paid > b.expected + 0.01 THEN 'OVERPAID'
       ELSE 'PAID' END AS recon_status
FROM billable b LEFT JOIN paid p USING (trip_id)
UNION ALL
SELECT trip_id, NULL, first_payment_date, 0, 'NO_TRIP', net_paid, duplicate_count, 'ORPHAN'
FROM paid WHERE trip_id NOT IN (SELECT trip_id FROM refined.trips);

-- Critical reconciliation gate. Thresholds mirror local config for these checks.
-- Local ingestion-count and accepted-amount checks require extra cloud audit fields.
ASSERT (SELECT COALESCE(SAFE_DIVIDE(COUNTIF(t.trip_id IS NULL), COUNT(*)),0)
        FROM refined.payments p LEFT JOIN (SELECT DISTINCT trip_id FROM refined.trips) t USING (trip_id)) <= 0.01 AS 'orphan payments above 1%';
ASSERT (SELECT COALESCE(SAFE_DIVIDE(SUM(duplicate_count), (SELECT COUNT(*) FROM refined.payments)),0)
        FROM refined.payment_reconciliation) <= 0.02 AS 'duplicate payments above 2%';
ASSERT (SELECT COALESCE(SAFE_DIVIDE(COUNTIF(expected > 0 AND recon_status IN ('UNPAID','PARTIALLY_PAID','OVERPAID')),
        COUNTIF(expected > 0)),0) FROM refined.payment_reconciliation) <= 0.12
        AS 'trip/payment mismatch above 12%';
ASSERT (SELECT COALESCE(SAFE_DIVIDE(COUNTIF(sequence_flag<>'OK'), COUNT(*)),0) FROM refined.trip_state)
        <= 0.02 AS 'impossible trip sequences above 2%';

ASSERT (SELECT COUNTIF(expected=0 AND sequence_flag='OK' AND recon_status<>'ORPHAN' AND ABS(net_paid)>0.01)
        FROM refined.payment_reconciliation)=0 AS 'payments on nonbillable trips';

-- Marts. CREATE OR REPLACE is atomic per table; a failed run leaves the previous version.
CREATE OR REPLACE TABLE mart.fact_trip
PARTITION BY booking_date CLUSTER BY pickup_zone, vehicle_id AS
SELECT t.trip_id,
  TO_HEX(SHA256(CONCAT(@salt, t.rider_id))) AS rider_key,
  TO_HEX(SHA256(CONCAT(@salt, t.driver_id))) AS driver_key,
  t.vehicle_id, v.vehicle_type, v.service_zone, t.pickup_zone, t.drop_zone, t.booking_channel,
  DATE(t.booking_time) AS booking_date, t.booking_time, s.current_status, s.cancel_stage,
  s.pickup_wait_sec, s.duration_sec, s.started_at, s.completed_at
FROM refined.trips t JOIN refined.trip_state s USING (trip_id)
LEFT JOIN refined.vehicles v USING (vehicle_id)
WHERE s.sequence_flag = 'OK';

CREATE OR REPLACE TABLE mart.revenue_daily_zone
PARTITION BY business_date CLUSTER BY pickup_zone AS
SELECT business_date, pickup_zone, COUNTIF(expected > 0) AS billable_trips,
  SUM(expected) AS expected_amount, SUM(net_paid) AS net_revenue,
  COUNTIF(recon_status='PAID') AS paid, COUNTIF(recon_status='UNPAID') AS unpaid,
  COUNTIF(recon_status='PARTIALLY_PAID') AS partially_paid,
  COUNTIF(recon_status='OVERPAID') AS overpaid, SUM(duplicate_count) AS duplicate_payments
FROM refined.payment_reconciliation
WHERE recon_status <> 'ORPHAN' AND sequence_flag = 'OK'
GROUP BY business_date, pickup_zone;

CREATE OR REPLACE TABLE mart.demand_5min
PARTITION BY DATE(window_start) CLUSTER BY pickup_zone AS
SELECT t.pickup_zone,
  TIMESTAMP_SECONDS(300 * DIV(UNIX_SECONDS(e.event_time), 300)) AS window_start,
  COUNT(DISTINCT e.trip_id) AS bookings
FROM refined.trip_events e JOIN refined.trips t USING (trip_id)
WHERE e.status = 'BOOKED' GROUP BY 1, 2;
