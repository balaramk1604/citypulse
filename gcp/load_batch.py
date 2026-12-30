"""Upload batch CSVs to Cloud Storage and load raw BigQuery tables with ingestion metadata.

    python gcp/load_batch.py --project PROJECT --bucket BUCKET
Needs: pip install google-cloud-storage google-cloud-bigquery ; gcloud auth application-default login
"""
import argparse
import hashlib
from datetime import date
from pathlib import Path

from google.cloud import bigquery, storage

FILES = ["trips", "payments", "vehicles", "drivers", "service_incidents"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--source_dir", default="workspace/source")
    args = ap.parse_args()
    bq, bucket = bigquery.Client(args.project), storage.Client(args.project).bucket(args.bucket)

    for name in FILES:
        path = Path(args.source_dir) / f"{name}.csv"
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        batch = f"{name}-{digest[:12]}"
        done = list(bq.query(f"SELECT 1 FROM raw.{name} WHERE _batch_id='{batch}' LIMIT 1").result())
        if done:
            print("skip (already loaded)", batch)
            continue
        blob = bucket.blob(f"raw/source={name}/ingestion_date={date.today()}/batch_id={batch}/{path.name}")
        blob.metadata = {"sha256": digest}
        blob.upload_from_filename(path)

        columns = path.open(encoding="utf-8").readline().strip().split(",")
        temp = f"{args.project}.raw._tmp_{name}"
        config = bigquery.LoadJobConfig(
            schema=[bigquery.SchemaField(c, "STRING") for c in columns], skip_leading_rows=1,
            source_format="CSV", write_disposition="WRITE_TRUNCATE")
        bq.load_table_from_uri(f"gs://{args.bucket}/{blob.name}", temp, job_config=config).result()
        cols = ", ".join(columns)
        bq.query(f"INSERT INTO raw.{name} ({cols}, _batch_id, _ingested_at) "
                 f"SELECT {cols}, '{batch}', CURRENT_TIMESTAMP() FROM `{temp}`").result()
        bq.delete_table(temp)
        print("loaded", batch)


if __name__ == "__main__":
    main()
