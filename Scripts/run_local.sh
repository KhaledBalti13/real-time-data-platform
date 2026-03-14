#!/usr/bin/env sh
set -eu
cd app
docker compose up -d --build
echo "UI: http://localhost:8501"
