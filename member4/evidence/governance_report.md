# Governance and cost evidence (local simulation)

## Access tests

| role | statement | result |
|---|---|---|
| sa-analytics | `SELECT * FROM mart.revenue_daily_zone` | ALLOW |
| sa-analytics | `SELECT * FROM raw.records` | DENY: sa-analytics has no read access to ['raw'] |
| sa-analytics | `DELETE FROM raw.records` | DENY: sa-analytics has no write access to ['raw'] |
| sa-analytics | `UPDATE mart.fact_trip SET current_status='X'` | DENY: sa-analytics has no write access to ['mart'] |
| sa-ingestion | `SELECT * FROM mart.fact_trip` | DENY: sa-ingestion has no read access to ['mart'] |
| sa-processing | `SELECT * FROM refined.trips` | ALLOW |

## Partition-pruning estimate (refined.gps_events, 5 columns)

- Broad scan: 2,184,640 bytes
- One-day partition filter (2026-12-01): 150,880 bytes
- Reduction: 93.1%

Estimate from BigQuery logical type sizes. In a real project capture the figure with
`bq query --dry_run` using gcp/bigquery/04_cost_comparison.sql.
