from datetime import datetime,timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator 
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.operators.gcs import GCSCreateBucketOperator
from airflow.providers.google.cloud.transfers.gcs_to_gcs import GCSToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from google.cloud import bigquery

PROJECT_ID = "vaarahi-gcp-67"
GCP_CONN_ID = "google_cloud_default" 

# default arguments for the DAG
default_args = {
    "owner" : "multiple_operator_file",
    "depends_on_past" : False,
    "start_date" : datetime(2026,11,1),
    "retries" : 2,
    "retry_delay" : timedelta(minutes=1)
}

# create a DAG instance
dag = DAG(
    dag_id = "multiple_operator_file_dag",
    default_args = default_args,
    description = "A dag with multiple operators",
    schedule = "*/8 * * * *",
    catchup = False,
    tags = ["Bash","Python","Empty"]
)



#Tasks creation 
# Task 1 : Start Task
start_task = EmptyOperator(
    task_id = "Start",
)

# Task 2 : Creation bucket using GCS bucket 
create_bucket = GCSCreateBucketOperator(
    task_id = "create_bucket",
    bucket_name = "vaarahi-gcp-67-bucket-ts-{{ ds_nodash }}",
    location = "asia-south1",
    storage_class = "STANDARD",
    project_id = PROJECT_ID,
    gcp_conn_id = GCP_CONN_ID,
    dag = dag
)

# Task 3 : Copy file from one bucket to another 
cp_file = GCSToGCSOperator(
    task_id="copy_file",
    source_bucket="usecase_kpi_matrix_01",
    source_object="usecase_kpi_matrix_01/olist_products_dataset.csv",
    destination_bucket="vaarahi-gcp-67-bucket-ts-{{ ds_nodash }}",
    destination_object="usecase_kpi_matrix_01/olist_products_dataset.csv",
    exact_match=True,
    gcp_conn_id=GCP_CONN_ID,
    dag=dag
)

# Task 4 : creation of dataset using bash operator
create_dataset = BashOperator(
    task_id="create_dataset",
    bash_command="bq --location=asia-south1 mk --dataset "
                 "{{ params.project_id }}:airflow_end_to_end_ds_{{ ds_nodash }}",
    params={"project_id": PROJECT_ID},
    dag=dag
)

# Function to create a table in BigQuery
def create_bq_table(project_id, dataset_id, table_id):

    client = bigquery.Client(project=project_id)

    full_table_id = f"{project_id}.{dataset_id}.{table_id}"

    schema = [
        bigquery.SchemaField("product_id", "STRING"),
        bigquery.SchemaField("product_category_name", "STRING"),
        bigquery.SchemaField("product_name_lenght", "INTEGER"),
        bigquery.SchemaField("product_description_lenght", "INTEGER"),
        bigquery.SchemaField("product_photos_qty", "INTEGER"),
        bigquery.SchemaField("product_weight_g", "FLOAT"),
        bigquery.SchemaField("product_length_cm", "FLOAT"),
        bigquery.SchemaField("product_height_cm", "FLOAT"),
        bigquery.SchemaField("product_width_cm", "FLOAT")
    ]

    table = bigquery.Table(full_table_id, schema=schema)

    table = client.create_table(table, exists_ok=True)

    print(
        f"Created table: "
        f"{table.project}.{table.dataset_id}.{table.table_id}"
    )

# Task 5 : create table using python operator 
create_table = PythonOperator(
    task_id="create_table",
    python_callable=create_bq_table,
    op_kwargs={
        "project_id": PROJECT_ID,
        "dataset_id": "airflow_end_to_end_ds_{{ ds_nodash }}",
        "table_id": "olist_products_table"
    },
    dag=dag
)


# Task 6: Load data from GCS bucket to BigQuery
load_data = GCSToBigQueryOperator(
    task_id="load_data_to_bigquery",

    bucket="vaarahi-gcp-67-bucket-ts-{{ ds_nodash }}",

    source_objects=[
        "usecase_kpi_matrix_01/olist_products_dataset.csv"
    ],

    destination_project_dataset_table=(
        "vaarahi-gcp-67."
        "airflow_end_to_end_ds_{{ ds_nodash }}."
        "olist_products_table"
    ),

    schema_fields=[
        {"name": "product_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "product_category_name", "type": "STRING", "mode": "NULLABLE"},
        {"name": "product_name_lenght", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "product_description_lenght", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "product_photos_qty", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "product_weight_g", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "product_length_cm", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "product_height_cm", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "product_width_cm", "type": "FLOAT", "mode": "NULLABLE"}
    ],

    source_format="CSV",
    skip_leading_rows=1,
    autodetect=False,

    write_disposition="WRITE_TRUNCATE",

    gcp_conn_id=GCP_CONN_ID,
    dag=dag
)


# Task 7 : End Task
end_task = EmptyOperator(
    task_id = "END"
)



start_task >> [create_bucket,create_dataset, create_table] >> cp_file >> load_data >> end_task
