from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="backfill_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 11, 29),
    catchup=False,
) as dag:

    run_backfill = BashOperator(
        task_id="run_backfill",
        bash_command="python /opt/airflow/backfill/backfill.py",
    )