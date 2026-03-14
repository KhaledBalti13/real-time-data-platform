from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="silver_to_gold",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/10 * * * *",
    catchup=False,
    tags=["realtime", "medallion"],
) as dag:
    run_aggregator = BashOperator(
        task_id="run_aggregator",
        bash_command="echo 'In AWS this would trigger an ECS task for the aggregator container'",
    )
