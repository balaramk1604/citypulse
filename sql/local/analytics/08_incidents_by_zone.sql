-- Incident severity and resolution time by zone
SELECT t.pickup_zone, i.severity, COUNT(*) AS incidents,
  COUNT(*) FILTER (WHERE i.resolution_status = 'OPEN') AS still_open,
  ROUND(AVG(date_diff('minute', i.incident_time, i.resolved_time)), 1) AS avg_resolution_min
FROM refined.incidents i JOIN refined.trips t USING (trip_id)
GROUP BY 1, 2 ORDER BY 1, 2;
