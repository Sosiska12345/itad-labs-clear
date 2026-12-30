"""DAG ЛР № 8: сборка dbt-моделей после загрузки исходных данных."""

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sensors.external_task import ExternalTaskSensor

DATASET_SLUG = os.getenv("DATASET_SLUG", "hour_data")
SOURCE_FILENAME = os.getenv("SOURCE_FILENAME", "hour.csv")
RAW_BUCKET = os.getenv("RAW_BUCKET", "raw")
S3_CONN_ID = os.getenv("S3_CONN_ID", "s3_conn")
DBT_PROJECT_DIR = "/opt/airflow/project/dbt"
DBT_TARGET_DIR = "/tmp/dbt-target-lab08"
DBT_LOG_DIR = "/tmp/dbt-logs-lab08"

# Те же значения, что и в переменных dbt_project.yml, но для логической даты запуска.
DBT_VARS = (
    '{"source_ingested_on": "{{ ds }}", '
    '"dataset_slug": "' + DATASET_SLUG + '", '
    '"source_filename": "' + SOURCE_FILENAME + '"}'
)

with DAG(
    dag_id="dbt_build",
    description="ЛР № 8: dbt build staging, quarantine, marts и тестов после загрузки raw",
    start_date=datetime(2026, 9, 16),
    # Логическая дата снимка проекта — ровно 2026-09-16.
    end_date=datetime(2026, 9, 16, 23, 59, 59),
    schedule="@daily",
    # Один плановый запуск на фиксированную логическую дату снимка (2026-09-16).
    catchup=True,
    tags=["dbt", "mart"],
) as dag:

    wait_for_ingest_raw = ExternalTaskSensor(
        task_id="wait_for_ingest_raw",
        external_dag_id="ingest_raw",
        external_task_id="load_to_raw",
        allowed_states=["success"],
        mode="reschedule",
        poke_interval=30,
        timeout=600,
    )

    wait_for_raw_data = S3KeySensor(
        task_id="wait_for_raw_data",
        bucket_name=RAW_BUCKET,
        bucket_key=(
            f"{DATASET_SLUG}/ingested_on={{{{ ds }}}}/{SOURCE_FILENAME}"
        ),
        aws_conn_id=S3_CONN_ID,
        mode="reschedule",
        poke_interval=30,
        timeout=600,
    )

    dbt_build_task = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROJECT_DIR} "
            f"--target-path {DBT_TARGET_DIR} "
            f"--log-path {DBT_LOG_DIR} "
            "--no-partial-parse "
            f"--vars '{DBT_VARS}'"
        ),
    )

    [wait_for_ingest_raw, wait_for_raw_data] >> dbt_build_task
