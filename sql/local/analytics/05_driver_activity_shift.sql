-- Driver activity and completed trips by day and shift
SELECT booking_date,
  CASE WHEN hour(booking_time) BETWEEN 6 AND 13 THEN 'MORNING'
       WHEN hour(booking_time) BETWEEN 14 AND 21 THEN 'EVENING' ELSE 'NIGHT' END AS shift,
  COUNT(DISTINCT driver_key) AS active_drivers,
  COUNT(*) FILTER (WHERE current_status = 'COMPLETED') AS completed_trips
FROM mart.fact_trip GROUP BY 1, 2 ORDER BY 1, 2;
