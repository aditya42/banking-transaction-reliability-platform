#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bash init.sh
docker compose build api
docker compose up -d --wait db kafka jaeger api wiremock prometheus grafana
docker compose exec -T api python verify.py exercise
docker compose up -d worker
docker compose exec -T api python verify.py recover
