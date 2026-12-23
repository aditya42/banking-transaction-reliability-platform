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
mkdir -p reports
docker compose up -d worker
docker compose stop worker
docker compose exec -T api python verify.py exercise | tee reports/scenarios.txt
docker compose restart api
docker compose up -d --wait api worker projector
docker compose exec -T api python verify.py recover | tee -a reports/scenarios.txt
python3 - <<'PY'
from pathlib import Path
import os
report = Path("reports/scenarios.txt")
lines = sorted(s for s in report.read_text().splitlines() if s.startswith("PASS "))
if [line.split()[1] for line in lines] != [f"{i:02d}" for i in range(1, 13)]:
    raise SystemExit("Missing or duplicate critical scenario result")
report.write_text("\n".join(lines) + "\n")
if os.getenv("GITHUB_STEP_SUMMARY"):
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print("### Critical banking scenarios\n", file=summary)
        for line in lines:
            print("- " + line, file=summary)
PY
