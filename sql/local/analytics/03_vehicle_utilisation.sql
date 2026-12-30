-- Utilisation = on-trip hours / (active vehicles x 24h x days in the data)
WITH period AS (SELECT date_diff('day', MIN(booking_date), MAX(booking_date)) + 1 AS days FROM mart.fact_trip),
fleet AS (SELECT vehicle_type, service_zone, COUNT(*) AS vehicles FROM refined.vehicles
          WHERE active_flag = 'Y' GROUP BY 1, 2),
busy AS (SELECT f.vehicle_type, f.service_zone, SUM(f.duration_sec) / 3600.0 AS busy_hours
         FROM mart.fact_trip f JOIN refined.vehicles v USING (vehicle_id)
         WHERE v.active_flag = 'Y' GROUP BY 1, 2)
SELECT fleet.vehicle_type, fleet.service_zone, fleet.vehicles,
  ROUND(COALESCE(busy_hours, 0), 1) AS busy_hours,
  ROUND(100 * COALESCE(busy_hours, 0) / (fleet.vehicles * 24 * days), 2) AS utilisation_pct
FROM fleet LEFT JOIN busy USING (vehicle_type, service_zone) CROSS JOIN period
ORDER BY utilisation_pct DESC;
