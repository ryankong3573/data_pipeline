from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id = "dbt_daily",
    schedule = "@daily",
    start_date=datetime(2026, 11, 29),
    catchup=False,
) as dag:

    dbt_run = BashOperator(
        task_id = "dbt_run",
        bash_command = "cd /opt/airflow/crypto_bi && dbt run",
    )

    dbt_test = BashOperator(
        task_id = "dbt_test",
        bash_command = "cd /opt/airflow/crypto_bi && dbt test"
    )

    dbt_run >> dbt_test