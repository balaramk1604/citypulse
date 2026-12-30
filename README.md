# CityPulse: Real-Time Mobility Intelligence (Day 09 hackathon)

## Run in VS Code
1. Unzip, then **File > Open Folder** and pick the `citypulse` folder.
2. Install Python 3.10+ and the VS Code **Python** extension.
3. Terminal > New Terminal:
   - Windows: `python -m venv .venv` then `.venv\Scripts\python -m pip install -r requirements.txt` then `.venv\Scripts\python run_all.py`
   - Mac/Linux: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && .venv/bin/python run_all.py`
4. Open `workspace/outputs/dashboard.html` in a browser.

After choosing the `.venv` interpreter (Ctrl+Shift+P > Python: Select Interpreter), **F5** also works.
`run_all.py --small` is a quicker demo. Tests: `python -m unittest discover -s tests -v`.

A `[CRITICAL] mart_publish_blocked` line during drill 6 is **expected**: it proves the gate works.

## What is simulated vs real
Nothing here has been deployed to Google Cloud.

| Layer | Runs locally (tested) | GCP code (not deployed) |
|---|---|---|
| Cloud Storage | `workspace/gcs/{raw,quarantine,curated}` | `gcp/load_batch.py`, Terraform |
| Pub/Sub + DLQ | `citypulse/pubsub.py` | `gcp/publish_events.py`, Terraform |
| Dataflow | `citypulse/ingest.py` | `gcp/dataflow/pipeline.py` (file mode tested on Beam DirectRunner; Pub/Sub/BigQuery mode untested) |
| BigQuery | DuckDB, `sql/local` | `gcp/bigquery` (syntax-parsed only) |
| Dataform | assertions as quality gate | `gcp/dataform` |
| Composer | `citypulse/pipeline.py` (retries) | `gcp/composer` |
| Monitoring | JSON logs, alert checks | Terraform alert policies |
| IAM / secrets | `config/iam_policy.json` (demonstration only) | Terraform service accounts, Secret Manager |

## Folder map
`citypulse/` code · `sql/local/` models and 10 analytics · `contracts/` data contracts ·
`failure_drills.py` 6 incidents · `gcp/` cloud version · `docs/` design and team split

## Requirement checklist
| Requirement | Where |
|---|---|
| A landing, checksum, contracts, quarantine | `ingest.py`, `validation.py`, `contracts/` |
| B topics, event time, dedup, 5-min windows, lateness, DLQ | `pubsub.py`, `ingest.py` (`Watermark`) |
| C raw/refined/mart, upsert, audit tables | `sql/local/schema.sql`, `gcp/bigquery/01-02` |
| D lifecycle, impossible sequences, backfill | `trip_state.sql`, drills 2 and 3 |
| E reconciliation, gate, scorecard | `reconciliation.sql`, `quality.py`, analytics 10 |
| F 10 analytics | `sql/local/analytics/` -> `workspace/outputs/analytics/` |
| G IAM, masking, cost | `governance.py`, `docs/governance_cost.md` |
| Failure drills (6 of 6) | `workspace/outputs/evidence/` |

## Data note
All data is synthetic. Two columns were added to `trips.csv` beyond the brief (`fare_amount`,
`booking_channel`) and one to incidents (`resolved_time`): reconciliation, channel cancellation
rate and resolution time cannot be computed without them.
