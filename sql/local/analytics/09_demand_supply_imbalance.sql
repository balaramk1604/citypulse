-- Zones where hourly demand exceeds the distinct vehicles that served it
WITH hourly AS (
  SELECT pickup_zone, date_trunc('hour', booking_time) AS hr,
    COUNT(*) AS demand, COUNT(DISTINCT vehicle_id) FILTER (WHERE current_status = 'COMPLETED') AS supply
  FROM mart.fact_trip GROUP BY 1, 2)
SELECT pickup_zone, COUNT(*) AS hours_observed,
  COUNT(*) FILTER (WHERE demand > supply) AS shortage_hours,
  SUM(demand) - SUM(supply) AS demand_vehicle_gap,
  ROUND(SUM(demand) * 1.0 / NULLIF(SUM(supply), 0), 3) AS demand_supply_ratio
FROM hourly GROUP BY 1 ORDER BY demand_supply_ratio DESC;
