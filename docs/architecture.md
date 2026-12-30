# Architecture

```mermaid
flowchart LR
  S[Source systems: CSV and JSON] --> GCS[Cloud Storage raw]
  S --> PS[Pub/Sub: trip, gps, payment]
  PS --> DF[Dataflow: validate, dedup, 5-min windows]
  PS -. 5 failed attempts .-> DLQ[Dead-letter topic]
  DF -. invalid .-> Q[Quarantine / rejected_events]
  GCS --> RAW[(BigQuery raw)]
  DF --> RAW
  RAW --> REF[(refined: MERGE, trip state, reconciliation)]
  REF --> G{Quality gate}
  G -- pass --> MART[(mart)]
  G -- fail --> ALERT[Keep previous mart and alert]
  C[Cloud Composer] --> REF
```

## Contracts and validation
JSON schemas are in `contracts/`; `citypulse/validation.py` enforces them locally and in Dataflow.
Payment and envelope checks are in the same file. Reason codes: MALFORMED_JSON, MISSING_FIELD,
UNSUPPORTED_SCHEMA_VERSION, UNSUPPORTED_EVENT_TYPE, UNSUPPORTED_STATUS, BAD_IDENTIFIER, BAD_TYPE,
BAD_TIMESTAMP, EVENT_TIME_IN_FUTURE, COORDINATES_OUT_OF_RANGE, SPEED_OUT_OF_RANGE,
HEADING_OUT_OF_RANGE, AMOUNT_OUT_OF_RANGE.

Identifier mismatch between systems (`trp-000001`, `veh-7`) is solved by `normalise_id`.

## Time handling
- `event_time` (when it happened), `publish_time` (when sent) and `processing_time` are stored separately.
- Windows: fixed 5 minutes on event time. Watermark delay 2 minutes, allowed lateness 10 minutes.
- ON_TIME / LATE_UPDATED (window corrected) / TOO_LATE (stored, fixed by backfill).
- Marts are rebuilt from refined events, so they include every late event after the next run.

## Ack, retry, dead-letter
Delivery is at-least-once. A message is acknowledged only after the data is written. Unparseable
messages are retried 5 times, then dead-lettered. Contract violations are quarantined immediately,
since retrying cannot fix them. Replay: fix the message and publish it again; `event_id` makes it safe.

## Retention and versioning
Raw objects: versioned, Nearline after 30 days, deleted after 180. Raw BigQuery batch tables:
90-day partition expiry. Breaking contract changes need a new `schema_version`.

## Recovery and backfill
Stages are idempotent: rerun the whole pipeline. BigQuery: trigger the DAG with `start_date`
and `end_date`. Locally: `transform_and_publish(..., full_refresh=True)`.

## Scale test
Default run: 25,000 trips, about 55,000 GPS records and 122,000 trip/payment events.
Raise `trips` / `gps_events` in `config/settings.json` to go further. On GCP, publish at increasing
rates and watch oldest-unacked-message age and Dataflow watermark age.

## Known limits
- Local consumer is single-process and holds one file in memory.
- Vehicle utilisation counts on-trip time only, against 24h availability (no driver shift data).
- Demand/supply uses vehicles that completed a trip that hour as the supply proxy.
