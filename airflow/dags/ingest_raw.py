"""DAG ЛР № 2: ожидание HTTP-источника и загрузка неизменённого файла в raw (SeaweedFS)."""
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.http.sensors.http import HttpSensor

SOURCE_HTTP_CONN_ID = "source_http_conn"
S3_CONN_ID = "s3_conn"
# Хост задаётся в AIRFLOW_CONN_SOURCE_HTTP_CONN (.env), здесь - путь на этом хосте.
SOURCE_ENDPOINT = "spain/catalonia/barcelona/2026-09-17/data/listings.csv.gz"
SOURCE_URL = f"https://data.insideairbnb.com/{SOURCE_ENDPOINT}"
# Без User-Agent Inside Airbnb возвращает 403.
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}


def upload_to_raw(source_url, dataset_slug, file_name, s3_conn_id, **context):
    """Скачивает файл без изменений и кладёт его в бакет raw с партицией ingested_on={{ ds }}."""
    hook = S3Hook(aws_conn_id=s3_conn_id)

    if not hook.check_for_bucket(bucket_name="raw"):
        raise ValueError("Бакет 'raw' не найден. Выполните `docker compose up -d`: DAG бакет не создаёт.")

    s3_key = f"{dataset_slug}/ingested_on={context['ds']}/{file_name}"

    if hook.check_for_key(key=s3_key, bucket_name="raw"):
        print(f"Объект уже существует: s3://raw/{s3_key}. Загрузка пропущена, объект не изменён.")
        return

    response = requests.get(source_url, headers=HEADERS, timeout=300)
    response.raise_for_status()
    hook.load_bytes(bytes_data=response.content, key=s3_key, bucket_name="raw", replace=False)
    print(f"Загружено {len(response.content)} байт: s3://raw/{s3_key}")


default_args = {
    "owner": "student",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ingest_raw",
    default_args=default_args,
    description="Загрузка сырых данных Inside Airbnb (Барселона) в Data Lake",
    schedule="@daily",
    start_date=datetime(2026, 11, 30),
    end_date=datetime(2026, 11, 30),
    catchup=True,
    max_active_runs=1,
    tags=["lab2", "ingestion"],
) as dag:
    wait_for_primary_source = HttpSensor(
        task_id="wait_for_primary_source",
        http_conn_id=SOURCE_HTTP_CONN_ID,
        endpoint=SOURCE_ENDPOINT,
        method="HEAD",
        headers=HEADERS,
        poke_interval=60,
        timeout=600,
    )

    load_to_raw = PythonOperator(
        task_id="load_to_raw",
        python_callable=upload_to_raw,
        op_kwargs={
            "source_url": SOURCE_URL,
            "dataset_slug": "inside_airbnb_barcelona",
            "file_name": "listings.csv.gz",
            "s3_conn_id": S3_CONN_ID,
        },
    )

    wait_for_primary_source >> load_to_raw
