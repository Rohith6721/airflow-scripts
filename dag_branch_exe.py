from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.gcs import GCSCreateBucketOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator

PROJECT_ID = "vaarahi-gcp-67"
GCP_CONN_ID = "google_cloud_default"
LOCATION = "asia-south1"

# SRC_BUCKET = "usecase_kpi_matrix_01"
# SRC_OBJECT = "usecase_kpi_matrix_01/olist_products_dataset.csv"  # verify with: gcloud storage ls -r gs://usecase_kpi_matrix_01

# DEST_BUCKET = "vaarahi-gcp-67-bucket-ts-{{ ds_nodash }}"
# DEST_OBJECT = "usecase_kpi_matrix_01/olist_products_dataset.csv"

SRC_BUCKET = "usecase_kpi_matrix_01"
SRC_OBJECT = "olist_products_dataset.csv"  # file is at the bucket root

DEST_BUCKET = "vaarahi-gcp-67-bucket-ts-{{ ds_nodash }}"
DEST_OBJECT = "usecase_kpi_matrix_01/olist_products_dataset.csv"  # keep: load_data reads this path

DATASET = "airflow_end_to_end_ds_{{ ds_nodash }}"
TABLE = "olist_products_table"

SCHEMA = [
    {"name": "product_id", "type": "STRING", "mode": "NULLABLE"},
    {"name": "product_category_name", "type": "STRING", "mode": "NULLABLE"},
    {"name": "product_name_lenght", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "product_description_lenght", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "product_photos_qty", "type": "INTEGER", "mode": "NULLABLE"},
    {"name": "product_weight_g", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "product_length_cm", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "product_height_cm", "type": "FLOAT", "mode": "NULLABLE"},
    {"name": "product_width_cm", "type": "FLOAT", "mode": "NULLABLE"},
]

default_args = {
    "owner": "multiple_branch_operator_file",
    "depends_on_past": False,
    "start_date": datetime(2026, 11, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


def create_bq_table(project_id, dataset_id, table_id):
    from google.cloud import bigquery  # imported here to keep DAG parsing fast

    client = bigquery.Client(project=project_id)
    schema = [bigquery.SchemaField(f["name"], f["type"], mode=f["mode"]) for f in SCHEMA]
    table = client.create_table(
        bigquery.Table(f"{project_id}.{dataset_id}.{table_id}", schema=schema),
        exists_ok=True,
    )
    print(f"Table ready: {table.project}.{table.dataset_id}.{table.table_id}")


with DAG(
    dag_id="multiple_branch_operator_file_dag",
    default_args=default_args,
    description="A dag with multiple operators",
    # schedule="@daily",  # names are date-based, so one run per day; use None while testing
    schedule=timedelta(minutes=8), 
    catchup=False,
    max_active_runs=1,
    tags=["Bash", "Python", "Empty"],
) as dag:

    start_task = EmptyOperator(task_id="Start")

    create_bucket = GCSCreateBucketOperator(
        task_id="create_bucket",
        bucket_name=DEST_BUCKET,
        location=LOCATION,
        storage_class="STANDARD",
        project_id=PROJECT_ID,
        gcp_conn_id=GCP_CONN_ID,
    )

    copy_file = GCSToGCSOperator(
        task_id="copy_file",
        source_bucket=SRC_BUCKET,
        source_object=SRC_OBJECT,
        destination_bucket=DEST_BUCKET,
        destination_object=DEST_OBJECT,
        exact_match=True,
        source_object_required=True,  # fail here if the source file isn't found
        gcp_conn_id=GCP_CONN_ID,
    )

    # Idempotent: only creates the dataset if it doesn't exist yet
    create_dataset = BashOperator(
        task_id="create_dataset",
        bash_command=(
            f"bq show {PROJECT_ID}:{DATASET} >/dev/null 2>&1 || "
            f"bq --location={LOCATION} mk --dataset {PROJECT_ID}:{DATASET}"
        ),
    )

    create_table = PythonOperator(
        task_id="create_table",
        python_callable=create_bq_table,
        op_kwargs={"project_id": PROJECT_ID, "dataset_id": DATASET, "table_id": TABLE},
    )

    load_data = GCSToBigQueryOperator(
        task_id="load_data_to_bigquery",
        bucket=DEST_BUCKET,
        source_objects=[DEST_OBJECT],
        destination_project_dataset_table=f"{PROJECT_ID}.{DATASET}.{TABLE}",
        schema_fields=SCHEMA,
        source_format="CSV",
        skip_leading_rows=1,
        autodetect=False,
        write_disposition="WRITE_TRUNCATE",
        gcp_conn_id=GCP_CONN_ID,
    )

    end_task = EmptyOperator(task_id="END")

    # Two parallel branches that join before the load
    start_task >> create_bucket >> copy_file
    start_task >> create_dataset >> create_table
    [copy_file, create_table] >> load_data >> end_task