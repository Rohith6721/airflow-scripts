from datetime import datetime,timedelta 
from airflow import DAG
from airflow.providers.empty import EmptyOperator 
from airflow.operators.python import PythonOperator 
from google.cloud import storage

# GCP Configuration
proj_id = "vaarahi-gcp-67"
location = "us-east1"

# Local file path 
file_path = "E:\new_usecase\Brazilian_ecom_orders_datasets\olist_sellers_dataset"

# GCS File Name 
dest_file_name = "olist_sellers_dataset.csv"

default_args = {
    "owner" : "python_empty_operator",
    "depends_on_past" : False,
    "start_date" : datetime(2026, 1, 1),
    "retries" : 2,
    "retry_delay" : timedelta(minutes=1),
}

# function to create a bucket 
def create_bucket(**context):
    ds_nodash = context['ts_nodash'].lower()
    bucket_name = f"vaarahi_gcp_67_bucket_{ds_nodash}" 
    client = storage.client(project=proj_id)
    bucket = client.bucket(bucket_name)
    buc   