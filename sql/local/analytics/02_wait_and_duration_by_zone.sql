-- Average pickup wait time (booked -> arrived) and trip duration by zone
SELECT pickup_zone, COUNT(*) AS trips,
  ROUND(AVG(pickup_wait_sec) / 60, 2) AS avg_wait_min,
  ROUND(AVG(duration_sec) / 60, 2) AS avg_duration_min
FROM mart.fact_trip GROUP BY pickup_zone ORDER BY avg_wait_min DESC;
