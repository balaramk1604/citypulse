-- Trips and booking demand by service zone and five-minute interval (busiest 50)
SELECT pickup_zone, window_start, bookings
FROM mart.demand_5min ORDER BY bookings DESC, window_start, pickup_zone LIMIT 50;
