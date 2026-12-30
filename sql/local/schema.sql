-- DuckDB simulation of BigQuery. Partitioning/clustering DDL lives in gcp/bigquery/01_ddl.sql
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS refined;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

-- grain: one row per source line per batch (immutable)
CREATE TABLE IF NOT EXISTS raw.records (
  source VARCHAR, batch_id VARCHAR, line_no BIGINT, payload VARCHAR, ingested_at TIMESTAMP,
  PRIMARY KEY (source, batch_id, line_no));

CREATE TABLE IF NOT EXISTS audit.objects (
  object_path VARCHAR PRIMARY KEY, source VARCHAR, batch_id VARCHAR, sha256 VARCHAR,
  ingested_at TIMESTAMP, state VARCHAR);
CREATE TABLE IF NOT EXISTS audit.rejected_events (
  rejection_key VARCHAR PRIMARY KEY, source VARCHAR, record_id VARCHAR, reason_code VARCHAR,
  raw_record VARCHAR, batch_id VARCHAR, rejected_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS audit.processing_runs (
  run_id VARCHAR, source VARCHAR, batch_id VARCHAR, received BIGINT, accepted BIGINT,
  rejected BIGINT, duplicate BIGINT, late BIGINT, amount_accepted DOUBLE, status VARCHAR,
  finished_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS audit.publish_log (
  run_id VARCHAR, check_name VARCHAR, actual DOUBLE, threshold DOUBLE, passed BOOLEAN,
  checked_at TIMESTAMP);

-- business keys are the primary keys; every load is an idempotent upsert
CREATE TABLE IF NOT EXISTS refined.vehicles (
  vehicle_id VARCHAR PRIMARY KEY, vehicle_type VARCHAR, capacity INTEGER,
  service_zone VARCHAR, active_flag VARCHAR, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.drivers (
  driver_id VARCHAR PRIMARY KEY, driver_type VARCHAR, home_zone VARCHAR,
  active_flag VARCHAR, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.trips (
  trip_id VARCHAR PRIMARY KEY, booking_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR,
  vehicle_id VARCHAR, pickup_zone VARCHAR, drop_zone VARCHAR, booking_time TIMESTAMP,
  trip_start_time TIMESTAMP, trip_end_time TIMESTAMP, trip_status VARCHAR,
  booking_channel VARCHAR, fare_amount DOUBLE, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.incidents (
  incident_id VARCHAR PRIMARY KEY, trip_id VARCHAR, incident_time TIMESTAMP,
  incident_type VARCHAR, severity VARCHAR, resolution_status VARCHAR,
  resolved_time TIMESTAMP, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.payments (
  payment_id VARCHAR PRIMARY KEY, trip_id VARCHAR, source_trip_id VARCHAR,
  payment_time TIMESTAMP, amount DOUBLE, payment_status VARCHAR, payment_method VARCHAR,
  transaction_reference VARCHAR, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.trip_events (
  event_id VARCHAR PRIMARY KEY, trip_id VARCHAR, status VARCHAR, source_sequence INTEGER,
  event_time TIMESTAMP, publish_time TIMESTAMP, processing_time TIMESTAMP,
  lateness VARCHAR, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS refined.gps_events (
  event_id VARCHAR PRIMARY KEY, trip_id VARCHAR, vehicle_id VARCHAR, event_time TIMESTAMP,
  publish_time TIMESTAMP, processing_time TIMESTAMP, latitude DOUBLE, longitude DOUBLE,
  speed_kmph DOUBLE, heading DOUBLE, device_id VARCHAR, lateness VARCHAR, batch_id VARCHAR);

-- grain: one row per trip, rebuilt deterministically from trip_events
CREATE TABLE IF NOT EXISTS refined.trip_state (
  trip_id VARCHAR PRIMARY KEY, current_status VARCHAR, last_event_time TIMESTAMP,
  booked_at TIMESTAMP, assigned_at TIMESTAMP, arrived_at TIMESTAMP, started_at TIMESTAMP,
  completed_at TIMESTAMP, cancelled_at TIMESTAMP, cancel_stage VARCHAR,
  pickup_wait_sec BIGINT, duration_sec BIGINT, sequence_flag VARCHAR);

-- live 5-minute event-time GPS windows maintained by the streaming consumer
CREATE TABLE IF NOT EXISTS refined.gps_windows (
  window_start TIMESTAMP PRIMARY KEY, events BIGINT, late_updates BIGINT);
