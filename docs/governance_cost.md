# Governance, IAM and cost

| Service account | Can do |
|---|---|
| sa-ingestion | create objects in the bucket, publish to Pub/Sub |
| sa-processing | Dataflow worker, subscribe, edit the BigQuery datasets |
| sa-analytics | read `mart` only, run query jobs |

- **Secrets:** the pseudonymisation salt lives in Secret Manager (`citypulse-salt`). The local run
  uses the `CITYPULSE_SALT` environment variable with a clearly non-secret default.
- **Masking:** rider and driver ids are salted SHA-256 hashes in the mart. Raw and refined keep the
  originals and are not granted to analysts.
- **Logging:** structured logs go to Cloud Logging (default 30-day retention); extend for audit logs
  if policy requires.
- **Partitioning** skips whole days when the query filters on the partition column.
- **Clustering** skips blocks when filtering on the leading cluster column. It helps little on small
  tables (under about 1 GB), on filters that skip the leading column, or when most values are selected.
- **Evidence:** `workspace/outputs/governance_report.md` (estimate). On GCP use
  `gcp/bigquery/04_cost_comparison.sql`.
