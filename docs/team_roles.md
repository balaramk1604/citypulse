# Team split (4 members)

| Member | Owns | Files | Demo |
|---|---|---|---|
| 1 | Landing, data contracts, IAM | `generate.py`, `validation.py`, `contracts/`, `governance.py`, `terraform/` | quarantine folder, access tests |
| 2 | Pub/Sub, streaming, Dataflow | `pubsub.py`, `ingest.py`, `gcp/dataflow/` | drills 1, 3, 4 |
| 3 | Warehouse, MERGE, trip lifecycle | `sql/local/`, `gcp/bigquery/`, `dataform/` | drills 2, 5 |
| 4 | Reconciliation, analytics, monitoring, integration, cost | `quality.py`, `reporting.py`, `pipeline.py`, `composer/` | drill 6, dashboard, cost report |

Put your names in the first column. Everyone must be able to explain the full flow.

## Questions everyone should be able to answer
1. **Why don't replays inflate totals?** Every record has a business key and only unseen keys are inserted.
2. **Why can't an old status overwrite a new one?** State is recomputed from all events, ordered by event_time, source_sequence, event_id.
3. **What happens to a very late GPS ping?** Stored in refined, left out of the live window, then added by backfill.
4. **What if the job dies before the mart update?** Refined is committed, mart is untouched; rerun.
5. **When is revenue blocked?** When orphan, duplicate, mismatch, impossible-sequence, rejection or amount-delta checks exceed `config/settings.json`.
6. **Quarantine vs dead-letter?** Quarantine: readable but invalid. Dead-letter: cannot be processed after retries.
7. **Is this running on GCP?** No. It is a local simulation with the GCP code and design alongside.
