#!/usr/bin/env bash
set -euo pipefail

docker exec dw-superset python3 /app/superset_scripts/register_datasets.py
docker exec dw-superset python3 /app/superset_scripts/create_dashboard.py
