#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
[[ "${COMPOSE_PROJECT_NAME:-}" == bank-ci-* ]]
docker compose exec -T api python -c 'from verify import call; assert call("/api/state")[1]["count"] == 3'
mkdir -p reports
python contract.py
mvn -B -ntp test gatling:test -Dgatling.simulationClass=bank.ReadSimulation
docker run --rm --network host -i grafana/k6:0.57.0 run - < load.js | tee reports/k6.txt
curl -fsS http://localhost:8080/api/state | jq -e '.count == 4 and .reconciled'
curl -fsS 'http://localhost:9090/api/v1/query?query=bank_pending_events' | jq -e '.data.result[0].value[1] == "0"'
curl -fsS http://localhost:16686/api/services | jq -e '.data | index("bank-api") != null'
dashboard_password=$(sed -n 's/^DASHBOARD_PASSWORD=//p' .env)
curl -fsS -u "admin:$dashboard_password" http://localhost:3000/api/dashboards/uid/bank-ledger | jq -e '.dashboard.panels | length == 2'
