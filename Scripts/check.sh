#!/usr/bin/env sh
set -eu

echo "Checking containers..."
cd app
docker compose ps

echo ""
echo "Checking parquet counts inside UI container..."
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/raw -type f -name '*.parquet' | wc -l || true"
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/clean -type f -name '*.parquet' | wc -l || true"
MSYS_NO_PATHCONV=1 docker exec -it ui sh -lc "find /data/gold -type f -name '*.parquet' | wc -l || true"

echo ""
echo "Done."
