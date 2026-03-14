from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="bronze_to_silver",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/5 * * * *",
    catchup=False,
    tags=["realtime", "medallion"],
) as dag:
    run_cleaner = BashOperator(
        task_id="run_cleaner",
        bash_command="echo 'In AWS this would trigger an ECS task for the cleaner container'",
    )
