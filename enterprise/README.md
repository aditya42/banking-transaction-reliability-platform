# Banking reliability lab

A customer loses a response after sending money. Can another API replica answer the retry without charging them again? Can the bank publish a receipt after its publisher recovers? This profile runs those experiments with synthetic INR balances.

## Run locally

Use Docker Compose v2, Bash and OpenSSL. From this folder run

```sh
bash init.sh
docker compose build api
docker compose up -d --wait
```

Open [the ledger](http://127.0.0.1:8080), transfer ₹125 from A101 to A102 and click **Replay last request**. The posting count should stay at one. Reverse it to return both accounts to their opening balances. Reversals create compensating journal entries. They require available funds.

| Interface | How to inspect it |
| --- | --- |
| REST | [State](http://127.0.0.1:8080/api/state) returns the latest 25 receipts, balances and reconciliation result. |
| GraphQL | [Explorer](http://127.0.0.1:8080/graphql) accepts `{ transfer(id:"1") { sender recipient amount } }`. Amount is a string of paise to preserve 64-bit values. |
| gRPC | Use `grpcurl -plaintext -import-path . -proto bank.proto -d '{"id":"1"}' 127.0.0.1:50051 bank.v1.Ledger/GetTransfer`. |
| Grafana | [Posting reliability](http://127.0.0.1:3000/d/bank-ledger) shows attempts by result and pending events. Log in as admin with DASHBOARD_PASSWORD from the generated .env file. |
| Prometheus | [Queries](http://127.0.0.1:9090) include `bank_pending_events` and `bank_requests_total`. |
| OpenTelemetry | Open [Jaeger](http://127.0.0.1:16686) and select bank-api to inspect HTTP traces. |

Stop with `docker compose down`. Keep .env with the database volume. PostgreSQL persists across stops. Kafka and monitoring data are disposable.

## Failure model

```mermaid
flowchart TD
  A[POST transfer] --> B[Lock request key]
  B --> C{Existing key?}
  C -->|Yes| D[Return receipt or conflict]
  C -->|No| E[Lock accounts in name order]
  E --> F[Commit balances, entries, receipt and outbox]
  F --> G[Return receipt]
  F --> H[Worker claims pending event]
  H --> I{Kafka acknowledged?}
  I -->|Yes| J[Mark sent]
  I -->|No| H
```

Send integer paise via the following request. Repeating it returns HTTP 200 and the same ID after the initial 201. Changing the amount on the same key returns 409.

```sh
curl -i http://127.0.0.1:8080/api/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-001' \
  -d '{"sender":"A101","recipient":"A102","amount":12500}'
```

Use a fresh key with `{"reversal_of":1}` and the actual receipt ID to reverse. Successful keys are global and permanent in this lab. The database serializes competing reversals on the original row. The snapshot reads a consistent view of both legs and each account's drift.

Stop the publisher with `docker compose stop worker`, submit a new payment and watch the backlog rise. Run `docker compose start worker` to drain it. A crash after acknowledgement and before marking a row sent can repeat an event. Consumers must deduplicate topic `bank.postings.v1` by transfer ID. Delivery order across keys is unspecified.

## Reproduce CI

Stop the interactive stack first to free the loopback ports. Use Linux with Docker, Python 3.12 in a virtual environment, Java 21, Maven, curl and jq. These tests require a fresh, isolated database. They temporarily inject a credit constraint and submit synthetic transfers.

```sh
export COMPOSE_PROJECT_NAME=bank-ci-$(date +%s)
python -m pip install pact-python==3.4.1
bash run.sh
bash qualify.sh
# Remove only this disposable test project and its volumes
docker compose down -v
unset COMPOSE_PROJECT_NAME
```

- The Python suite verifies rollback, concurrent retries, competing withdrawals and reversals, cross-protocol receipts and actual Kafka delivery after a delayed worker start.
- Pact generates a consumer contract from a mock and verifies the reconciliation response against the live provider after three postings.
- REST Assured posts a fourth transfer, observes a WireMock gateway outage and retries against FastAPI. Gatling checks 40 reads. Four k6 users replay the same key for ten seconds. All responses must pass and p95 latency must stay below one second. The journal must still contain four postings.
- GitHub Actions uploads Pact, Surefire, Gatling, k6 and security evidence. Bandit, pip-audit and Gitleaks run in a separate job. The pinned [DevSecOps repository](https://github.com/aditya42/devsecops-security-quality-gates) parses Gitleaks output. The Java-specific release pipeline in that repository is outside this Python lab.

## Kubernetes

Build the image as above. Install kind and kubectl and run `bash kind.sh` on a machine with no existing bank-lab cluster. It creates a disposable cluster with two API replicas, one worker, PostgreSQL and Kafka. The script posts once, retries against each pod and checks broker acknowledgement. Inspect with `kubectl --context kind-bank-lab get pods`. Remove the disposable cluster with `kind delete cluster --name bank-lab`.

## Deployment boundary

This is a private engineering lab. It has no customer authentication, tenant isolation, transport encryption, managed key rotation or regulatory certification. Kubernetes storage is ephemeral. Brokers and databases are single-instance. The reconciliation query scans the full journal. Never expose these services to the internet, connect real payment rails or use personal data.

## Critical banking scenarios

Run `bash run.sh` with a fresh qualification project as described above. The integration job requires all 12 distinct results. See the Actions job summary or download `banking-evidence` and open `reports/scenarios.txt`.

| ID | Scenario | Evidence required |
| --- | --- | --- |
| 01 | Duplicate payments | Twelve submissions, one creation, eleven replays and one receipt ID |
| 02 | Concurrent transfers | Only one of two competing withdrawals clears |
| 03 | Insufficient balance | HTTP 409 with an unchanged snapshot |
| 04 | Idempotent retries | Original ID on retry, conflict on a changed amount |
| 05 | Credit failure | Forced credit constraint failure leaves original balances and no receipt |
| 06 | Reversal | Competing requests create one linked reversal and restore balances |
| 07 | Ledger reconciliation | A one-paisa journal error is detected and repaired in the test database |
| 08 | Duplicate Kafka events | Republish a consumed record and verify the delivery counter rises without another reporting row |
| 09 | Eventual consistency | Compare every projected amount and reversal link to the original ledger within 60 seconds |
| 10 | Service recovery | Stop publisher before posting, restart API and publisher, retry and read the backlog from Kafka |
| 11 | Sensitive data masking | Audit output contains only the last two account characters. Public REST results omit request keys |
| 12 | Audit trail | Validate amounts, timestamps and reversal links. Reject UPDATE, DELETE and TRUNCATE |

[Audit export](http://127.0.0.1:8080/api/audit) shows the latest 100 committed postings. Synthetic account aliases remain visible in operational screens and event payloads. Audit rows share the posting transaction. Existing receipts are backfilled on startup. Database owners can change the trigger, so this is an application safeguard, not independent regulatory audit storage.

The projector commits PostgreSQL before its Kafka offset. Redelivery increments a diagnostic counter on one row per transfer. A conflicting amount or reversal link fails processing. The projector never writes account balances.
