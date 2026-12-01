
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from google.cloud import storage


# --------------------------------------------------
# 1. GCP CONFIGURATION
# --------------------------------------------------

PROJECT_ID = "vaarahi-gcp-67"

# Existing source bucket
SOURCE_BUCKET = "usecase_kpi_matrix_01"

# Source CSV file
SOURCE_OBJECT = "olist_sellers_dataset.csv"

# Destination bucket base name
BUCKET_NAME = "vaarahi-rohith-bucket-airflow-test"

# Destination bucket name with Airflow execution timestamp
BUCKET_NAME_TEMPLATE = f"{BUCKET_NAME}-{{{{ ts_nodash | lower }}}}"

# GCS bucket location
BUCKET_LOCATION = "asia-south1"

# Destination file name
DESTINATION_OBJECT = "olist_sellers_dataset.csv"


# --------------------------------------------------
# 2. CREATE GCS BUCKET
# --------------------------------------------------

def create_bucket(bucket_name):

    client = storage.Client(project=PROJECT_ID)

    # Check whether bucket already exists
    existing_bucket = client.lookup_bucket(bucket_name)

    if existing_bucket is None:

        client.create_bucket(
            bucket_name,
            project=PROJECT_ID,
            location=BUCKET_LOCATION
        )

        print(f"Bucket created successfully: {bucket_name}")

    else:

        print(f"Bucket already exists: {bucket_name}")


# --------------------------------------------------
# 3. COPY FILE FROM SOURCE TO DESTINATION BUCKET
# --------------------------------------------------

def upload_file(bucket_name):

    client = storage.Client(project=PROJECT_ID)

    # Get source bucket
    source_bucket = client.bucket(SOURCE_BUCKET)

    # Get source file
    source_blob = source_bucket.blob(SOURCE_OBJECT)

    # Check whether source file exists
    if not source_blob.exists(client=client):
        raise FileNotFoundError(
            f"Source file not found: gs://{SOURCE_BUCKET}/{SOURCE_OBJECT}"
        )

    # Get destination bucket
    destination_bucket = client.bucket(bucket_name)

    # Copy file from source bucket to destination bucket
    source_bucket.copy_blob(
        source_blob,
        destination_bucket,
        new_name=DESTINATION_OBJECT
    )

    print(
        f"File copied successfully!\n"
        f"Source: gs://{SOURCE_BUCKET}/{SOURCE_OBJECT}\n"
        f"Destination: gs://{bucket_name}/{DESTINATION_OBJECT}"
    )


# --------------------------------------------------
# 4. DEFAULT ARGUMENTS
# --------------------------------------------------

default_args = {

    "owner": "airflow",

    "depends_on_past": False,

    "start_date": datetime(2026, 11, 30),

    "retries": 2,

    "retry_delay": timedelta(minutes=1)

}


# --------------------------------------------------
# 5. DEFINE DAG
# --------------------------------------------------

with DAG(

    dag_id="airflow_python_empty",

    default_args=default_args,

    description="Create GCS bucket and copy CSV file between buckets",

    schedule="*/8 * * * *",

    catchup=False,

    tags=["python_operator", "gcs", "file_copy"]

) as dag:


    # Starting task
    start = EmptyOperator(
        task_id="start"
    )


    # Create destination bucket
    create_bucket_task = PythonOperator(

        task_id="create_bucket",

        python_callable=create_bucket,

        op_kwargs={
            "bucket_name": BUCKET_NAME_TEMPLATE
        }

    )


    # Copy CSV file
    upload_file_task = PythonOperator(

        task_id="upload_file",

        python_callable=upload_file,

        op_kwargs={
            "bucket_name": BUCKET_NAME_TEMPLATE
        }

    )


    # Ending task
    end = EmptyOperator(
        task_id="end"
    )


    # --------------------------------------------------
    # 6. TASK DEPENDENCIES
    # --------------------------------------------------

    start >> create_bucket_task >> upload_file_task >> end
