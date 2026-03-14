AWS deployment plan (Terraform)

This folder is a blueprint for deploying the same pipeline on AWS. It is not applied in this repo by default.

Typical mapping
Kafka broker: MSK or self managed Redpanda on ECS
Parquet storage: S3 (raw clean gold prefixes)
Compute services: ECS Fargate tasks for producer consumer cleaner aggregator and UI
Orchestration: MWAA (Airflow) or EventBridge schedules
Container images: ECR

How you would run
cd infra
terraform init
terraform plan
terraform apply

Keep costs in mind. If your free tier is over, do not apply.
