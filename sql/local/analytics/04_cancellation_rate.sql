-- Cancellation rate by booking channel, zone and lifecycle stage
WITH base AS (
  SELECT booking_channel, pickup_zone, COUNT(*) AS trips FROM mart.fact_trip GROUP BY 1, 2)
SELECT b.booking_channel, b.pickup_zone, f.cancel_stage, b.trips,
  COUNT(*) AS cancelled, ROUND(100.0 * COUNT(*) / b.trips, 2) AS cancel_rate_pct
FROM mart.fact_trip f JOIN base b USING (booking_channel, pickup_zone)
WHERE f.current_status = 'CANCELLED'
GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3;
