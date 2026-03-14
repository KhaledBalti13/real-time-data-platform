Airflow plan

This folder contains example DAGs for a production style deployment.
Local runs use Docker Compose only.
In AWS you would typically run these containers as ECS tasks and have Airflow (MWAA) trigger them on a schedule.

DAGs included
bronze_to_silver triggers the cleaner task
silver_to_gold triggers the aggregator task
