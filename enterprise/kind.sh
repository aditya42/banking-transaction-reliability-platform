#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
kind create cluster --name bank-lab --wait 90s
kind load docker-image bank-lab:local --name bank-lab
k() { kubectl --context kind-bank-lab "$@"; }
password=$(openssl rand -hex 24)
k create secret generic bank-lab --from-literal=password="$password" \
  --from-literal=url="postgresql://bank:$password@db/bank"
k apply -f k8s/lab.yaml
for service in db kafka api worker projector; do
  k rollout status deployment/"$service" --timeout=180s
done
k exec deployment/api -- python -c '
from verify import post, call
assert post("kube")[0] == 201
assert call("/api/state")[1]["reconciled"]
'
pods=$(k get pods -l app=api -o name)
[[ "$(wc -l <<<"$pods")" -eq 2 ]]
for pod in $pods; do
  k exec "$pod" -- python -c 'from verify import post; assert post("kube")[0] == 200'
done
k exec deployment/api -- python -c '
import store,time
store.start()
for _ in range(45):
    with store.pool.connection() as db:
        if db.execute("SELECT 1 FROM outbox JOIN posting_projection USING (transfer_id) WHERE sent IS NOT NULL").fetchone():
            break
    time.sleep(1)
else:
    raise RuntimeError("Worker or projection failed to converge")
'
