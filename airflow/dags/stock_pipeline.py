import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Make the scripts importable
import sys
sys.path.insert(0, "/opt/airflow/scripts")
from fetch_stock import main as fetch_and_store

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="stock_pipeline",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["stocks", "etl"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_and_store_stocks",
        python_callable=fetch_and_store,
    )
