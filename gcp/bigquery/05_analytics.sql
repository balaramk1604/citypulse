-- 1 Demand by zone and 5-minute interval
SELECT pickup_zone, window_start, bookings FROM mart.demand_5min ORDER BY bookings DESC LIMIT 50;

-- 2 Pickup wait and trip duration by zone
SELECT pickup_zone, COUNT(*) AS trips, ROUND(AVG(pickup_wait_sec)/60, 2) AS avg_wait_min,
  ROUND(AVG(duration_sec)/60, 2) AS avg_duration_min
FROM mart.fact_trip GROUP BY pickup_zone;

-- 3 Vehicle utilisation by type and zone
WITH period AS (SELECT DATE_DIFF(MAX(booking_date), MIN(booking_date), DAY) + 1 AS days FROM mart.fact_trip),
fleet AS (SELECT vehicle_type, service_zone, COUNT(*) AS vehicles FROM refined.vehicles
          WHERE active_flag='Y' GROUP BY 1, 2),
busy AS (SELECT f.vehicle_type, f.service_zone, SUM(f.duration_sec)/3600 AS busy_hours
         FROM mart.fact_trip f JOIN refined.vehicles v USING (vehicle_id)
         WHERE v.active_flag='Y' GROUP BY 1, 2)
SELECT fleet.vehicle_type, fleet.service_zone, fleet.vehicles,
  ROUND(100 * IFNULL(busy_hours, 0) / (fleet.vehicles*24*days), 2) AS utilisation_pct
FROM fleet LEFT JOIN busy USING (vehicle_type, service_zone) CROSS JOIN period;

-- 4 Cancellation rate by channel, zone, stage
WITH base AS (SELECT booking_channel, pickup_zone, COUNT(*) AS trips FROM mart.fact_trip GROUP BY 1, 2)
SELECT booking_channel, pickup_zone, f.cancel_stage, b.trips, COUNT(*) AS cancelled,
  ROUND(100 * COUNT(*) / b.trips, 2) AS cancel_rate_pct
FROM mart.fact_trip f JOIN base b USING (booking_channel, pickup_zone)
WHERE f.current_status='CANCELLED' GROUP BY 1, 2, 3, 4;

-- 5 Driver activity by day and shift
SELECT booking_date,
  CASE WHEN EXTRACT(HOUR FROM booking_time) BETWEEN 6 AND 13 THEN 'MORNING'
       WHEN EXTRACT(HOUR FROM booking_time) BETWEEN 14 AND 21 THEN 'EVENING' ELSE 'NIGHT' END AS shift,
  COUNT(DISTINCT driver_key) AS active_drivers,
  COUNTIF(current_status='COMPLETED') AS completed_trips
FROM mart.fact_trip GROUP BY 1, 2;

-- 6 Reconciliation and net revenue by day and zone
SELECT * FROM mart.revenue_daily_zone ORDER BY business_date, pickup_zone;

-- 7 GPS freshness and late arrivals
SELECT CASE WHEN d <= 30 THEN '0-30s' WHEN d <= 120 THEN '31s-2m' WHEN d <= 600 THEN '2-10m'
            WHEN d <= 3600 THEN '10-60m' ELSE '>1h' END AS delay_bucket,
  COUNT(*) AS events, COUNTIF(d > 600) AS delayed_over_10min, AVG(d) AS avg_delay_sec
FROM (SELECT TIMESTAMP_DIFF(publish_time, event_time, SECOND) AS d FROM refined.gps_events
      WHERE event_time IS NOT NULL)
GROUP BY delay_bucket;

-- 8 Incident severity and resolution time by zone
SELECT t.pickup_zone, i.severity, COUNT(*) AS incidents,
  AVG(TIMESTAMP_DIFF(i.resolved_time, i.incident_time, MINUTE)) AS avg_resolution_min
FROM refined.incidents i JOIN refined.trips t USING (trip_id) GROUP BY 1, 2;

-- 9 Demand/supply imbalance
WITH hourly AS (
  SELECT pickup_zone, TIMESTAMP_TRUNC(booking_time, HOUR) AS hr, COUNT(*) AS demand,
    COUNT(DISTINCT IF(current_status='COMPLETED', vehicle_id, NULL)) AS supply
  FROM mart.fact_trip GROUP BY 1, 2)
SELECT pickup_zone, COUNTIF(demand > supply) AS shortage_hours,
  SAFE_DIVIDE(SUM(demand), SUM(supply)) AS demand_supply_ratio
FROM hourly GROUP BY pickup_zone ORDER BY demand_supply_ratio DESC;

-- 10 Quality and freshness scorecard
SELECT stage, SUM(received) AS received, SUM(accepted) AS accepted,
  SUM(received)-SUM(accepted) AS not_accepted,
  MAX(IF(status='SUCCESS',finished_at,NULL)) AS last_successful_run,
  (SELECT COUNT(*) FROM audit.rejected_events) AS rejected_total,
  (SELECT COUNTIF(recon_status='PAID') FROM refined.payment_reconciliation) AS reconciled_trips,
  (SELECT COUNTIF(TIMESTAMP_DIFF(publish_time,event_time,SECOND)>600) FROM refined.gps_events) AS gps_delayed_over_10min
FROM audit.processing_runs GROUP BY stage;
-- Cloud audit schema lacks duplicate/late/amount counters; local output 10 includes those.
-- not_accepted is a remainder, not a rejection count.

-- Extension D: geospatial - GPS points per service area, including out-of-zone
WITH areas AS (
  SELECT 'WEST_HALF' AS area, ST_GEOGFROMTEXT('POLYGON((77.45 12.8,77.625 12.8,77.625 13.2,77.45 13.2,77.45 12.8))') AS geo
  UNION ALL
  SELECT 'EAST_HALF', ST_GEOGFROMTEXT('POLYGON((77.625 12.8,77.8 12.8,77.8 13.2,77.625 13.2,77.625 12.8))'))
SELECT IFNULL(a.area, 'OUT_OF_ZONE') AS area, COUNT(*) AS points
FROM refined.gps_events g
LEFT JOIN areas a ON ST_INTERSECTS(a.geo, ST_GEOGPOINT(g.longitude, g.latitude))
WHERE g.event_time IS NOT NULL GROUP BY area;

-- Extension H: lineage of a revenue KPI back to source events and identifiers
SELECT r.business_date, r.pickup_zone, r.trip_id, p.payment_id, p.transaction_reference,
  e.event_id, e.status
FROM refined.payment_reconciliation r
LEFT JOIN refined.payments p USING (trip_id)
LEFT JOIN refined.trip_events e ON e.trip_id = r.trip_id AND e.event_time IS NOT NULL
WHERE r.trip_id = 'T000001';
