# CityPulse Day 09 | Member 4 contribution

**Contributor:** Chanikya Gunji  
**Role:** Analytics & Demo (reconciliation, analytics, monitoring and integration)  
**Base:** supplied `citypulse_project.zip` snapshot. GCP code is a design equivalent; this package has been tested locally, not deployed in a cloud account.

## Installation on your existing Windows Git branch

1. Download and extract this ZIP to `C:\Users\Gunji Chanikya\Downloads\CityPulse_Member4_Analytics` (the extracted folder must directly contain `citypulse`, `sql`, `gcp`, `tests`, `member4`, `member4_demo.py` and this README).
2. Open CMD and enter your already cloned project.

```cmd
cd /d "C:\Users\Gunji Chanikya\citypulse"
git switch member4-analytics
git status
```

If the working tree is not clean, review or save your changes before copying. **Copy only the supplied contribution paths into the repository root; never replace the `.git` folder.** This ZIP contains only the contribution paths and evidence, not the full original pipeline. If teammates changed any overlapping source files since this ZIP snapshot, compare and merge their changes before replacing them.

```cmd
xcopy "%USERPROFILE%\Downloads\CityPulse_Member4_Analytics\*" "%USERPROFILE%\citypulse\" /E /I /Y
```

If Windows extracted the ZIP into a different folder (including an extra nested folder), use that exact source path instead. Inspect changes:

```cmd
git status
git diff --stat
python -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
python run_all.py --small
python member4_demo.py
python -m unittest discover -s tests -v
```

For full-scale evidence instead of `--small`, run `python run_all.py` (it recreates the ignored `workspace` folder), then `python member4_demo.py` again. Both generate synthetic input only. Open `workspace\outputs\dashboard.html` in your browser and `member4\CityPulse_Dashboard.xlsx` in Excel. `workspace\outputs\analytics` contains ten query outputs; `workspace\outputs\dashboard_data` contains workbook source tables.

## What changed

- `citypulse/quality.py`: keeps original gate behavior; checks source-to-target counts with a zero tolerance, excludes invalid trip sequences from the nonbillable-payment check (already handled by the sequence gate), uses an auditable correction ledger for amount reconciliation, records run ID on failures, and compares rates without premature rounding.
- `citypulse/reporting.py`: generates Excel-ready tables (zone aggregates, daily revenue, reconciliation, gate, quality) in CSV and JSON in addition to existing HTML and ten analytics exports. Optional builder `member4/build_dashboard.mjs` is included for environments with the bundled Artifact Tool runtime; it is not required to run on Windows. The Excel workbook is an actual full-run snapshot with a live zone-selector formula and editable charts; it is not connected live to DuckDB/BigQuery. After a rerun, paste regenerated CSVs into the matching source tabs starting B5, preserving headers, and adjust table/formula/chart ranges if the number of records changes. Update Dashboard C6 to reflect the exported publication state; use only published-mart revenue for decisions.
- `sql/local/analytics/`: all ten original queries included; output 09 relabels demand minus distinct completed-trip vehicles as a proxy gap, not actual unmet requests. Output 10 adds accepted payment totals and true latest successful-run timestamp. `reconciled_trips` is a global count repeated on each source row: do not sum it.
- `gcp/bigquery/03_reconcile_and_publish.sql`: corrected orphan denominator and billable mismatch count; protects against empty-denominator NULLs and adds nonbillable-payment gate. BigQuery script assertions precede revenue publication. Full cloud parity for source-to-target count and monetary checks requires extending cloud audit schema and loaders; cloud mart writes are atomic per table, not a cross-table transaction. No cloud verification was performed.
- `gcp/bigquery/05_analytics.sql`: operational freshness, payment counts and delays; existing cloud audit schema cannot separate duplicates, late or accepted payment amounts. Local SQL is the comprehensive equivalent.
- `member4_demo.py`: separately generated synthetic incident with 80 business duplicates and 40 orphan payments, check failure, unchanged entire revenue-mart digest, preservation of refined and raw data while blocked, audited reversal of the isolated bad batch, recovery, and re-publication. The reversal is a demo only, not production remediation.
- `tests/test_member4.py`: end-to-end assert for critical gate, stable mart snapshot, auditable correction and recovery.
- `member4/`: Excel dashboard, editable presentation, evidence directory (generated locally). No teammate screenshots or actual GCP console evidence are fabricated.

## Actual local results

Full scale: 25,000 input trips, 55,541 GPS input records, 122,808 stream events, 24,907 published trip rows, 21,897 completed, 3,010 cancelled, 7,507,684.43 net revenue in synthetic currency units. 223,179 source records = 221,644 accepted + 388 rejected + 1,147 duplicates; zero unaccounted. All eight critical checks passed; ten analytical CSV outputs produced. All six integrated failure drills and all five unit tests passed.

Isolated Member 4 drill: 120 injected payments accepted to refined storage, duplicate rate 4.981% vs 2% and orphan rate 2.250% vs 1%. Mart remained 84 rows with total 599,269.64 and identical row digest throughout. All 120 injected rows retained in raw and quarantined on correction, with 120 correction ledger entries; all eight recovery checks passed. Critical log during the incident is expected, not a failed demo.

All data is synthetic. The revenue mart is trusted under the configured thresholds (some tolerated discrepancies can remain); it is not a claim that every individual trip was paid. For actual deployment the team must provide its GCP project and service accounts, run the BigQuery scripts and verify the enhanced audit gates and costs.

## Evidence checklist for the team

| Role | Actual integrated evidence in package | Member screenshot / screen recording |
| --- | --- | --- |
| Member 1: Landing, contracts, IAM | full_run.log, governance_report.md, drill 4 | Request from member |
| Member 2: Pub/Sub, Dataflow equivalent | drills 1, 3 and 4 JSON, pipeline_log.jsonl | Request from member |
| Member 3: Warehouse and lifecycle | drills 2 and 5 JSON, analytics CSVs | Request from member |
| Member 4: Analytics & Demo | recovery_run.log, member4_recovery.json, workbook and test log | Record your own run |

## Submit your contribution

```cmd
git status
git add citypulse/quality.py citypulse/reporting.py sql/local/analytics gcp/bigquery/03_reconcile_and_publish.sql gcp/bigquery/05_analytics.sql member4_demo.py tests/test_member4.py MEMBER4_README.md member4
git diff --cached --stat
git commit -m "Member 4: Reconciliation gate, analytics and demo - Chanikya Gunji"
git push -u origin member4-analytics
```

If the push returns 403, accept the repository owner's collaborator invitation at https://github.com/notifications and verify you're signed in as `chanikyagunji`. If write permission is unavailable, fork the repository and push to your own fork. Do not force push. Create a pull request with title `Member 4: Analytics & Demo - Chanikya Gunji` and target the team branch agreed with Balaram.

## 60-second demo script

My contribution is Member 4, focusing on payment reconciliation, quality, reporting and analytics. I run the full pipeline locally using synthetic data. The quality gate checks the rejection, orphan, duplicate and mismatch rates, lifecycle errors and source-to-target counts and amounts. For the critical failure demo I inject duplicate and orphan payments into a separate workspace. The refined layer retains all arrivals, but critical thresholds fail, so the trusted revenue mart stays exactly unchanged. After an audited correction of the synthetic bad batch, all checks pass and the mart can publish again. The full run produces ten analytics and an Excel dashboard for demand, service performance and revenue. These are verified local results; GCP scripts are the deployment design.
