"""
Airflow DAG: UPI Fraud Pipeline
Runs Bronze→Silver and Silver→Gold Spark batch jobs hourly.
"""

import os
import json
import mimetypes
import boto3
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

def upload_dbt_docs_to_minio():
    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.environ.get("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
    bucket_name = "dbt-docs"
    
    s3 = boto3.client('s3',
                      endpoint_url=endpoint,
                      aws_access_key_id=access_key,
                      aws_secret_access_key=secret_key,
                      region_name='us-east-1')
    
    try:
        s3.head_bucket(Bucket=bucket_name)
    except Exception:
        s3.create_bucket(Bucket=bucket_name)
        policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": ["s3:GetObject"],
                "Resource": [f"arn:aws:s3:::{bucket_name}/*"]
            }]
        }
        s3.put_bucket_policy(Bucket=bucket_name, Policy=json.dumps(policy))

    target_dir = "/tmp/dbt_target"
    if not os.path.exists(target_dir):
        return

    for root, dirs, files in os.walk(target_dir):
        for file in files:
            local_path = os.path.join(root, file)
            s3_key = os.path.relpath(local_path, target_dir)
            content_type, _ = mimetypes.guess_type(local_path)
            s3.upload_file(
                local_path, 
                bucket_name, 
                s3_key,
                ExtraArgs={'ContentType': content_type or 'application/octet-stream'}
            )


default_args = {
    "owner": "arun",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

# Iceberg + AWS packages needed by Spark jobs
SPARK_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.7.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "org.postgresql:postgresql:42.7.3"
)

# Environment variables to pass to spark-submit
SPARK_ENV = os.environ.copy()
SPARK_ENV.update({
    "MINIO_ENDPOINT":     os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
    "MINIO_ROOT_USER":    os.environ.get("MINIO_ROOT_USER", "minioadmin"),
    "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
    "MINIO_BUCKET":       os.environ.get("MINIO_BUCKET", "lakehouse"),
    "POSTGRES_HOST":      os.environ.get("POSTGRES_HOST", ""),
    "POSTGRES_PORT":      os.environ.get("POSTGRES_PORT", "5432"),
    "POSTGRES_USER":      os.environ.get("POSTGRES_USER", ""),
    "POSTGRES_PASSWORD":  os.environ.get("POSTGRES_PASSWORD", ""),
    "ICEBERG_CATALOG_DB": os.environ.get("ICEBERG_CATALOG_DB", "iceberg_catalog"),
})

DBT_PROJECT_DIR = "/opt/airflow/dbt_project"
DBT_TARGET_DIR = "/tmp/dbt_target"

# DuckDB needs MinIO credentials to read from S3
DBT_ENV = os.environ.copy()
DBT_ENV.update({
    "MINIO_ENDPOINT":      os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
    "MINIO_ROOT_USER":     os.environ.get("MINIO_ROOT_USER", "minioadmin"),
    "MINIO_ROOT_PASSWORD": os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
})
# Make sure local bin is in PATH for dbt
if "/home/airflow/.local/bin" not in DBT_ENV.get("PATH", ""):
    DBT_ENV["PATH"] = "/home/airflow/.local/bin:" + DBT_ENV.get("PATH", "")

with DAG(
    dag_id="upi_fraud_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@hourly",
    catchup=False,
    tags=["spark", "iceberg", "minio", "fraud"],
    description="Bronze→Silver→Gold Spark batch jobs for UPI fraud scoring",
) as dag:

    silver_job = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"""
        spark-submit \\
            --master spark://spark-master:7077 \\
            --packages {SPARK_PACKAGES} \\
            --conf spark.jars.ivy=/opt/airflow/ivy_cache \\
            --conf spark.driver.memory=2g \\
            --conf spark.executor.memory=2g \\
            --conf spark.executor.memoryOverhead=512m \\
            --conf spark.executor.cores=2 \\
            --conf spark.sql.shuffle.partitions=20 \\
            /opt/airflow/jobs/bronze_to_silver.py
        """,
        env=SPARK_ENV,
    )

    gold_job = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"""
        spark-submit \\
            --master spark://spark-master:7077 \\
            --packages {SPARK_PACKAGES} \\
            --conf spark.jars.ivy=/opt/airflow/ivy_cache \\
            --conf spark.driver.memory=2g \\
            --conf spark.executor.memory=2g \\
            --conf spark.executor.memoryOverhead=512m \\
            --conf spark.executor.cores=2 \\
            --conf spark.sql.shuffle.partitions=20 \\
            /opt/airflow/jobs/silver_to_gold.py
        """,
        env=SPARK_ENV,
    )

    dbt_run = BashOperator(
    task_id="dbt_run",
    env={
        "HOME": "/home/airflow",
        "MINIO_ENDPOINT": "minio:9000",
        "MINIO_ROOT_USER": "minioadmin",
        "MINIO_ROOT_PASSWORD": "minioadmin",
        "PATH": "/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin",
    },
    bash_command="""
        mkdir -p /tmp/dbt_logs /tmp/dbt_target && \
        dbt run \
          --project-dir /opt/airflow/dbt_project \
          --profiles-dir /opt/airflow/dbt_project \
          --target-path /tmp/dbt_target \
          --log-path /tmp/dbt_logs \
          --no-use-colors
    """,

    )

    dbt_test = BashOperator(
    task_id="dbt_test",
    env={
        "HOME": "/home/airflow",
        "MINIO_ENDPOINT": "minio:9000",
        "MINIO_ROOT_USER": "minioadmin",
        "MINIO_ROOT_PASSWORD": "minioadmin",
        "PATH": "/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin",
    },
    bash_command="""
        mkdir -p /tmp/dbt_logs && \
        dbt test \
          --project-dir /opt/airflow/dbt_project \
          --profiles-dir /opt/airflow/dbt_project \
          --target-path /tmp/dbt_target \
          --log-path /tmp/dbt_logs \
          --no-use-colors
    """,
    )

    dbt_docs_generate = BashOperator(
    task_id="dbt_docs_generate",
    env={
        "HOME": "/home/airflow",
        "MINIO_ENDPOINT": "minio:9000",
        "MINIO_ROOT_USER": "minioadmin",
        "MINIO_ROOT_PASSWORD": "minioadmin",
        "PATH": "/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin",
    },
    bash_command="""
        mkdir -p /tmp/dbt_logs && \
        dbt docs generate \
          --project-dir /opt/airflow/dbt_project \
          --profiles-dir /opt/airflow/dbt_project \
          --target-path /tmp/dbt_target \
          --log-path /tmp/dbt_logs \
          --no-use-colors
    """,
    )

    upload_docs = PythonOperator(
        task_id="upload_dbt_docs_to_minio",
        python_callable=upload_dbt_docs_to_minio,
    )

    silver_job >> gold_job >> dbt_run >> dbt_test >> dbt_docs_generate >> upload_docs
