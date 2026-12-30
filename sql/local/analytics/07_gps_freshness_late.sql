-- GPS event freshness and late-arrival distribution
SELECT CASE WHEN d <= 30 THEN '1) 0-30s' WHEN d <= 120 THEN '2) 31s-2m'
            WHEN d <= 600 THEN '3) 2-10m' WHEN d <= 3600 THEN '4) 10-60m' ELSE '5) >1h' END AS delay_bucket,
  lateness, COUNT(*) AS events, ROUND(AVG(d), 1) AS avg_delay_sec, MAX(d) AS max_delay_sec
FROM (SELECT date_diff('second', event_time, publish_time) AS d, lateness FROM refined.gps_events)
GROUP BY 1, 2 ORDER BY 1, 2;
