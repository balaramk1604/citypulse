-- Datasets, partitioning and clustering. Run: bq query --use_legacy_sql=false < 01_ddl.sql
CREATE SCHEMA IF NOT EXISTS raw     OPTIONS(location='asia-south1');
CREATE SCHEMA IF NOT EXISTS refined OPTIONS(location='asia-south1');
CREATE SCHEMA IF NOT EXISTS mart    OPTIONS(location='asia-south1');
CREATE SCHEMA IF NOT EXISTS audit   OPTIONS(location='asia-south1');

-- RAW (append only, with ingestion metadata; expires after 90 days)
CREATE TABLE IF NOT EXISTS raw.trips (trip_id STRING, booking_id STRING, rider_id STRING,
  driver_id STRING, vehicle_id STRING, pickup_zone STRING, drop_zone STRING, booking_time STRING,
  trip_start_time STRING, trip_end_time STRING, trip_status STRING, booking_channel STRING,
  fare_amount STRING, _batch_id STRING, _ingested_at TIMESTAMP)
PARTITION BY DATE(_ingested_at) OPTIONS(partition_expiration_days=90);
CREATE TABLE IF NOT EXISTS raw.payments (payment_id STRING, trip_id STRING, payment_time STRING,
  amount STRING, payment_status STRING, payment_method STRING, transaction_reference STRING,
  _batch_id STRING, _ingested_at TIMESTAMP)
PARTITION BY DATE(_ingested_at) OPTIONS(partition_expiration_days=90);
CREATE TABLE IF NOT EXISTS raw.vehicles (vehicle_id STRING, vehicle_type STRING, capacity STRING,
  service_zone STRING, active_flag STRING, _batch_id STRING, _ingested_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raw.drivers (driver_id STRING, driver_type STRING, home_zone STRING,
  active_flag STRING, _batch_id STRING, _ingested_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raw.service_incidents (incident_id STRING, trip_id STRING,
  incident_time STRING, incident_type STRING, severity STRING, resolution_status STRING,
  resolved_time STRING, _batch_id STRING, _ingested_at TIMESTAMP);

-- Streaming landing tables written by Dataflow
CREATE TABLE IF NOT EXISTS raw.trip_events_stream (event_id STRING, trip_id STRING, status STRING,
  source_sequence INT64, event_time TIMESTAMP, publish_time TIMESTAMP, processing_time TIMESTAMP)
PARTITION BY DATE(event_time) CLUSTER BY trip_id;
CREATE TABLE IF NOT EXISTS raw.gps_events_stream (event_id STRING, trip_id STRING, vehicle_id STRING,
  event_time TIMESTAMP, publish_time TIMESTAMP, processing_time TIMESTAMP, latitude FLOAT64,
  longitude FLOAT64, speed_kmph FLOAT64, heading FLOAT64, device_id STRING)
PARTITION BY DATE(event_time) CLUSTER BY vehicle_id, trip_id;
CREATE TABLE IF NOT EXISTS raw.payments_stream (payment_id STRING, trip_id STRING,
  payment_time TIMESTAMP, amount NUMERIC, payment_status STRING, payment_method STRING,
  transaction_reference STRING) PARTITION BY DATE(payment_time);

-- REFINED (deduplicated). Grain and business key noted per table
CREATE TABLE IF NOT EXISTS refined.trips (  -- one row per trip_id
  trip_id STRING NOT NULL, booking_id STRING, rider_id STRING, driver_id STRING, vehicle_id STRING,
  pickup_zone STRING, drop_zone STRING, booking_time TIMESTAMP, booking_channel STRING,
  fare_amount NUMERIC, _batch_id STRING)
PARTITION BY DATE(booking_time) CLUSTER BY pickup_zone, trip_id;
CREATE TABLE IF NOT EXISTS refined.trip_events LIKE raw.trip_events_stream;  -- one row per event_id
CREATE TABLE IF NOT EXISTS refined.gps_events LIKE raw.gps_events_stream;    -- one row per event_id
CREATE TABLE IF NOT EXISTS refined.payments (payment_id STRING NOT NULL, trip_id STRING,
  payment_time TIMESTAMP, amount NUMERIC, payment_status STRING, payment_method STRING,
  transaction_reference STRING)                                 -- one row per payment_id
PARTITION BY DATE(payment_time) CLUSTER BY trip_id;
CREATE TABLE IF NOT EXISTS refined.vehicles (vehicle_id STRING, vehicle_type STRING,
  capacity INT64, service_zone STRING, active_flag STRING);
CREATE TABLE IF NOT EXISTS refined.drivers (driver_id STRING, driver_type STRING,
  home_zone STRING, active_flag STRING);
CREATE TABLE IF NOT EXISTS refined.incidents (incident_id STRING, trip_id STRING,
  incident_time TIMESTAMP, incident_type STRING, severity STRING, resolution_status STRING,
  resolved_time TIMESTAMP) PARTITION BY DATE(incident_time);
CREATE TABLE IF NOT EXISTS refined.trip_state (trip_id STRING NOT NULL, current_status STRING,
  last_event_time TIMESTAMP, booked_at TIMESTAMP, assigned_at TIMESTAMP, arrived_at TIMESTAMP,
  started_at TIMESTAMP, completed_at TIMESTAMP, cancelled_at TIMESTAMP, cancel_stage STRING,
  pickup_wait_sec INT64, duration_sec INT64, sequence_flag STRING)
CLUSTER BY trip_id;                                             -- one row per trip_id

-- AUDIT
CREATE TABLE IF NOT EXISTS audit.rejected_events (source STRING, record_id STRING,
  reason_code STRING, raw_record STRING, rejected_at TIMESTAMP)
PARTITION BY DATE(rejected_at);
CREATE TABLE IF NOT EXISTS audit.processing_runs (run_id STRING, stage STRING, status STRING,
  received INT64, accepted INT64, finished_at TIMESTAMP) PARTITION BY DATE(finished_at);

-- Dataflow window results: each firing appends a pane; the view keeps the latest per window
CREATE TABLE IF NOT EXISTS refined.stream_windows (window_start TIMESTAMP, events INT64,
  pane_index INT64, kind STRING) PARTITION BY DATE(window_start);
CREATE OR REPLACE VIEW refined.stream_windows_latest AS
SELECT * FROM refined.stream_windows WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY kind, window_start ORDER BY pane_index DESC) = 1;
