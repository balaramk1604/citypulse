# Data model

| Table | Grain | Business key | Partition (BigQuery) | Cluster |
|---|---|---|---|---|
| raw.records (local) / raw.* (BQ) | one source line per batch | batch + line | ingestion date | - |
| refined.trips | one booking | trip_id | booking_time | pickup_zone, trip_id |
| refined.trip_events | one status event | event_id | event_time | trip_id |
| refined.gps_events | one GPS ping | event_id | event_time | vehicle_id, trip_id |
| refined.payments | one payment record | payment_id | payment_time | trip_id |
| refined.trip_state | one trip | trip_id | - | trip_id |
| refined.payment_reconciliation | one trip or orphan | trip_id | - | pickup_zone, trip_id |
| mart.fact_trip | one valid trip | trip_id | booking_date | pickup_zone, vehicle_id |
| mart.revenue_daily_zone | day x zone | both | business_date | pickup_zone |
| mart.demand_5min | zone x window | both | window_start date | pickup_zone |
| audit.rejected_events | one rejected record | hash of source, record, reason | rejected_at | - |
| audit.processing_runs | run x source | run_id + source | finished_at | - |

**Why these clusters:** lifecycle and reconciliation join on `trip_id`; GPS questions filter by
`vehicle_id`; dashboards filter by zone.
