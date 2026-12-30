# Optional: deploy to a real GCP project (untested, can incur charges)

Dataflow streaming bills while running: cancel jobs after the demo and run `terraform destroy`.
Run `python run_all.py` first to create `workspace/source/`.

```bash
gcloud auth login && gcloud auth application-default login
gcloud config set project PROJECT
cd gcp/terraform && terraform init && terraform apply -var project=PROJECT -var bucket=BUCKET -var email=YOU && cd ../..
openssl rand -hex 16 | gcloud secrets versions add citypulse-salt --data-file=-
bq query --use_legacy_sql=false < gcp/bigquery/01_ddl.sql

pip install google-cloud-storage google-cloud-bigquery google-cloud-pubsub "apache-beam[gcp]"
# start one job each for --kind gps, trip, payment
python -m gcp.dataflow.pipeline --project PROJECT --kind gps --runner DataflowRunner --streaming \
  --region asia-south1 --temp_location gs://BUCKET/tmp --setup_file ./setup.py \
  --service_account_email sa-processing@PROJECT.iam.gserviceaccount.com

python gcp/load_batch.py --project PROJECT --bucket BUCKET
python gcp/publish_events.py --project PROJECT

bq query --use_legacy_sql=false --parameter=start_date:DATE:2026-12-01 --parameter=end_date:DATE:2026-12-31 < gcp/bigquery/02_merge.sql
bq query --use_legacy_sql=false --parameter=salt:STRING:"$(gcloud secrets versions access latest --secret=citypulse-salt)" < gcp/bigquery/03_reconcile_and_publish.sql
bq query --use_legacy_sql=false < gcp/bigquery/05_analytics.sql
```
