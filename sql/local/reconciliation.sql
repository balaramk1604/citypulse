-- Payment reconciliation (grain: one row per trip, plus one per orphan payment)
CREATE OR REPLACE TABLE refined.payment_reconciliation AS
WITH dedup AS (  -- same trip + transaction_reference + amount + status = one business charge
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY trip_id, transaction_reference, amount, payment_status
    ORDER BY payment_time, payment_id) AS rn
  FROM refined.payments
),
paid AS (
  SELECT trip_id,
    COALESCE(SUM(amount) FILTER (WHERE rn = 1 AND payment_status = 'CAPTURED'), 0)
      - COALESCE(SUM(amount) FILTER (WHERE rn = 1 AND payment_status = 'REFUNDED'), 0) AS net_paid,
    COUNT(*) FILTER (WHERE rn > 1) AS duplicate_count
  FROM dedup GROUP BY trip_id
),
billable AS (
  SELECT t.trip_id, t.pickup_zone,
    CAST(COALESCE(s.completed_at, t.booking_time) AS DATE) AS business_date,
    CASE WHEN s.current_status = 'COMPLETED' THEN t.fare_amount ELSE 0 END AS expected,
    COALESCE(s.sequence_flag, 'NO_EVENTS') AS sequence_flag
  FROM refined.trips t LEFT JOIN refined.trip_state s USING (trip_id)
)
SELECT b.trip_id, b.pickup_zone, b.business_date, b.expected,
  COALESCE(p.net_paid, 0) AS net_paid, COALESCE(p.duplicate_count, 0) AS duplicate_count,
  b.sequence_flag,
  CASE WHEN b.expected = 0 AND COALESCE(p.net_paid, 0) = 0 THEN 'NOT_BILLABLE'
       WHEN COALESCE(p.net_paid, 0) = 0 THEN 'UNPAID'
       WHEN p.net_paid < b.expected - 0.01 THEN 'PARTIALLY_PAID'
       WHEN p.net_paid > b.expected + 0.01 THEN 'OVERPAID'
       ELSE 'PAID' END AS recon_status
FROM billable b LEFT JOIN paid p USING (trip_id)
UNION ALL
SELECT p.trip_id, NULL, CAST(MIN(d.payment_time) AS DATE), 0, p.net_paid, p.duplicate_count,
       'NO_TRIP', 'ORPHAN'
FROM paid p JOIN dedup d USING (trip_id)
WHERE p.trip_id NOT IN (SELECT trip_id FROM refined.trips)
GROUP BY p.trip_id, p.net_paid, p.duplicate_count;
