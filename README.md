Real-time GitHub Events Data Platform

This project ingests GitHub public events in real time, streams them through a Kafka compatible broker, stores them as partitioned Parquet, and exposes a small UI to explore the latest activity. It follows a simple medallion pattern.

Bronze (raw): events written as partitioned Parquet files
Silver (clean): normalized schema with parsed timestamps and derived columns
Gold (aggregates): hourly rollups for quick analytics

What you get locally
Kafka compatible broker: Redpanda
Producer: polls GitHub Events API and publishes to a topic
Consumer: reads from the topic and writes Bronze Parquet to data/raw
Cleaner: transforms Bronze to Silver in data/clean
Aggregator: rolls Silver to Gold in data/gold
UI: Streamlit app to browse raw, clean, and gold

Folder layout
app/ contains Docker services and compose file
data/ is mounted into containers and holds raw clean gold
airflow/ contains example DAGs for a cloud style orchestration plan
infra/ contains Terraform for a typical AWS deployment (not applied here)
Scripts/ contains helper scripts for local checks

Quick start
1) Create your environment file
Copy .env.example to .env and set GITHUB_TOKEN

2) Start everything
From the repository root run
make up
or
cd app
docker compose up -d --build

3) Open the UI
Go to http://localhost:8501

4) Verify files are growing
On Git Bash:
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/raw -type f -name '*.parquet' | wc -l"
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/clean -type f -name '*.parquet' | wc -l"
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/gold -type f -name '*.parquet' | wc -l"

Stopping
make down
or
cd app
docker compose down

About deployment
The infra/ folder contains a Terraform plan for a typical AWS deployment. It is intentionally safe by default and does not create anything unless you run terraform apply.

Author
Khaled Balti
