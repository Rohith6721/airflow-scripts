from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator  # Airflow 3.x: airflow.providers.standard.operators.bash

ALERT_EMAILS = ["aakula.rohith6@gmail.com"]
PROJECT_ID = "vaarahi-gcp-67"
BUCKET_NAME = "vaarahi_rohith_bucket_airflow_test_1"
LOCATION = "asia-south2"

default_args = {
    "owner": "Sample Airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="sample_airflow_gcs_bucket_creation",
    default_args=default_args,
    description="A simple DAG to create a GCS bucket",
    schedule=None,          # one-off setup task: trigger manually
    catchup=False,
    max_active_runs=1,
    tags=["gcp", "gcs"],
) as dag:


    create_bucket = BashOperator(
        task_id="create_bucket_location",
        bash_command=f"gcloud storage buckets create gs://{BUCKET_NAME} --project={PROJECT_ID} --location={LOCATION} --default-storage-class=STANDARD",
        dag=dag
    )