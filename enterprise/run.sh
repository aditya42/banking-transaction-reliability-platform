#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bash init.sh
if [[ "${COMPOSE_PROJECT_NAME:-}" != bank-ci-* ]]; then
  echo "Use a fresh COMPOSE_PROJECT_NAME=bank-ci-<unique suffix> for qualification" >&2
  exit 1
fi
if [[ -n "$(docker compose ps -aq)" || -n "$(docker volume ls -q --filter label=com.docker.compose.project=$COMPOSE_PROJECT_NAME)" ]]; then
  echo "Use a fresh qualification project" >&2
  exit 1
fi
docker compose build api
docker compose up -d --wait db kafka jaeger api wiremock prometheus grafana
docker compose exec -T api python verify.py exercise
docker compose up -d worker
docker compose exec -T api python verify.py recover
