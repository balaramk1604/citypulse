"""Cloud Composer DAG: load -> merge -> reconcile/gate/publish, with retries and backfill.

Upload this file and gcp/bigquery/*.sql (into dags/sql/). Airflow Variables: project, bucket, salt.
Back with Secret Manager by configuring Composer's secrets backend for `salt`.
Backfill: trigger with {"start_date": "2026-12-01", "end_date": "2026-12-03"}.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


def bq_script(task_id, filename, params):
    return BigQueryInsertJobOperator(
        task_id=task_id, location="asia-south1",
        configuration={"query": {"query": "{% include '" + filename + "' %}", "useLegacySql": False,
                                 "parameterMode": "NAMED", "queryParameters": params}})


def param(name, kind, value):
    return {"name": name, "parameterType": {"type": kind}, "parameterValue": {"value": value}}


with DAG("citypulse_hourly", start_date=datetime(2026, 12, 1), schedule="@hourly", catchup=False,
         max_active_runs=1, template_searchpath="/home/airflow/gcs/dags/sql",
         default_args={"retries": 3, "retry_delay": timedelta(minutes=2),
                       "retry_exponential_backoff": True}) as dag:
    merge = bq_script("merge_refined", "02_merge.sql", [
        param("start_date", "DATE", "{{ dag_run.conf.get('start_date', macros.ds_add(ds, -1)) }}"),
        param("end_date", "DATE", "{{ dag_run.conf.get('end_date', macros.ds_add(ds, 1)) }}")])
    publish = bq_script("reconcile_gate_publish", "03_reconcile_and_publish.sql",
                        [param("salt", "STRING", "{{ var.value.salt }}")])
    merge >> publish
