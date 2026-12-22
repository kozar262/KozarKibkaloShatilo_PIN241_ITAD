from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

with DAG(
    dag_id="build_listings",
    description="Сборка staging, карантина, витрины и метрик",
    schedule="@daily",
    start_date=datetime(2026, 11, 30),
    end_date=datetime(2026, 11, 30),
    catchup=True,
    max_active_runs=1,
    tags=["lab8", "dbt"],
) as dag:
    wait_for_listings = ExternalTaskSensor(
        task_id="wait_for_listings",
        external_dag_id="ingest_raw",
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=10,
        timeout=900,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        cwd="/opt/airflow/project/dbt",
        bash_command="dbt build --profiles-dir . --vars \"{source_ingested_on: '{{ ds }}'}\"",
    )

    wait_for_listings >> dbt_build
