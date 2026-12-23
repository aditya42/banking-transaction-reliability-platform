# Banking Transaction Reliability & Quality Engineering Platform

[![Enterprise qualification](https://github.com/aditya42/banking-transaction-reliability-platform/actions/workflows/enterprise.yml/badge.svg)](https://github.com/aditya42/banking-transaction-reliability-platform/actions/workflows/enterprise.yml)

**[Enterprise lab →](enterprise/README.md)** Run the dashboard against Python FastAPI, PostgreSQL and Kafka. Verify retry safety across two Kubernetes replicas, inspect gRPC and GraphQL receipts, and view the CI evidence for contracts, performance and security.

```sh
cd enterprise
bash init.sh
docker compose build api
docker compose up -d --wait
```

Open [the dashboard](http://127.0.0.1:8080). Use synthetic data only and keep both profiles private. Stop one before launching the other on port 8080.

## Lightweight SQLite profile

A local bank simulator for investigating a common payment failure. A client sends a transfer, loses the response and retries. Does the customer get charged twice?

## Run the experiment

Use Python 3.12 with SQLite. The API, dashboard and reliability suite use only the standard library.

```sh
git clone https://github.com/aditya42/banking-transaction-reliability-platform.git
cd banking-transaction-reliability-platform
python3 -m unittest -v
python3 server.py
```

Open [the dashboard](http://127.0.0.1:8080). On a fresh database, send the default ₹125 from A101 to A102.

| Action | A101 | A102 | Journal rows |
|---|---:|---:|---:|
| Start | ₹10,000 | ₹5,000 | 0 |
| Transfer | ₹9,875 | ₹5,125 | 1 |
| Replay last request | ₹9,875 | ₹5,125 | 1 |
| Reverse | ₹10,000 | ₹5,000 | 2 |

Click **Reconcile** to reload balances and check every posting. A103 holds another ₹2,500. The total should stay ₹17,500. A restart preserves the ledger in `demo.sqlite`. Use `python3 server.py --db another.sqlite --port 8081` for a separate experiment.

## API

Repeat this request to observe HTTP 201 followed by 200 with the original transfer ID. Amounts are integer paise. Change the amount while keeping the key to trigger 409.

```sh
curl -i http://127.0.0.1:8080/api/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: payment-001' \
  -d '{"sender":"A101","recipient":"A102","amount":12500}'
curl http://127.0.0.1:8080/api/state
```

To reverse a transfer, POST `{"reversal_of":1}` to the same endpoint with a fresh key and the actual original ID. A reversal requires available funds. Only successful operations reserve keys. Keys are global to this simulator and retained for the life of the database.

## How reliability is tested

Each test starts a real HTTP server on an ephemeral port with an isolated temporary SQLite database. See [the test suite](test_reliability.py).

| Failure or risk | Expected evidence |
|---|---|
| Response lost and ledger reopened | Retry returns the original receipt |
| 24 identical requests across eight workers | One creation and 23 replays |
| 24 competing ₹1,000 withdrawals against ₹10,000 | Ten accepted, fourteen rejected, zero overdraft |
| SQL trigger aborts credit after debit | HTTP 503, original balances, no posting, successful retry after fault removal |
| Duplicate reversal | One compensating transfer, original history retained |
| Account drift or two incorrect but balanced entries | Reconciliation identifies the affected account or posting |
| Malformed amount, unknown account or changed request | Rejected without changing balances |

[Ledger](ledger.py) uses a separate connection per operation. SQLite BEGIN IMMEDIATE serializes writers before the key lookup. A guarded debit, credit, receipt and two signed entries commit together. The read path checks each leg against its receipt and reconstructs balances from opening amounts plus entries in one consistent snapshot. The dashboard shows the latest 25 receipts.

### Optional browser check

In a virtual environment, run the following to exercise transfer, replay, reversal and narrow-screen layout in Chromium.

```sh
python3 -m pip install playwright==1.52.0
python3 -m playwright install chromium
python3 smoke.py
```

## SQLite scope

Synthetic data only. Keep the server on loopback. There is no authentication, payment network, multi-node coordination or tamper-resistant audit storage. Reconciliation checks internal consistency and cannot detect coordinated edits to all records. SQLite serializes writes and reconciliation scans the journal, so this is a correctness demonstration for small datasets.
