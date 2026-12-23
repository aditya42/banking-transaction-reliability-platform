"""Run inside the API container against a fresh Compose stack."""
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc
from psycopg.errors import CheckViolation, RaiseException
from confluent_kafka import Consumer, Producer
import bank_pb2
import bank_pb2_grpc
import store


def call(path, body=None, key=""):
    req = Request("http://localhost:8080" + path, json.dumps(body).encode() if body else None,
                  {"Content-Type": "application/json", "Idempotency-Key": key})
    try:
        with urlopen(req, timeout=15) as res:
            return res.status, json.load(res)
    except HTTPError as e:
        return e.code, json.load(e)


def post(key, **changes):
    data = dict(sender="A101", recipient="A102", amount=12500)
    return call("/api/transfers", data | changes, key)


def passed(number, name):
    print(f"PASS {number:02d} {name}", flush=True)


def check_audit(state):
    status, audit = call("/api/audit")
    assert status == 200 and len(audit) == 3
    encoded = json.dumps(audit)
    assert not any(value in encoded for value in ("A101", "A102", "same-key", "request_key"))
    assert "request_key" not in json.dumps(state)
    receipts = {r["id"]: r for r in state["recent"]}
    assert {a["transfer_id"] for a in audit} == set(receipts)
    for entry in audit:
        receipt = receipts[entry["transfer_id"]]
        assert entry["source_mask"] == "**" + receipt["sender"][-2:]
        assert entry["destination_mask"] == "**" + receipt["recipient"][-2:]
        assert entry["amount"] == receipt["amount"]
        assert entry["recorded_at"] == receipt["created"]
        assert entry["original_id"] == receipt["reversal_of"]
        assert entry["action"] == ("reversed" if receipt["reversal_of"] else "posted")
    passed(11, "Sensitive data masking on audit export and request key removal")
    for sql in ("UPDATE posting_audit SET amount=0", "DELETE FROM posting_audit",
                "TRUNCATE posting_audit"):
        try:
            with store.pool.connection() as db:
                db.execute(sql)
        except RaiseException as error:
            assert "append-only" in str(error)
        else:
            raise AssertionError("Audit mutation succeeded")
    assert call("/api/audit")[1] == audit
    passed(12, "Append-only audit trail, timestamps and original receipt links")


def exercise():
    store.start()
    # Force the credit to fail after debit in this isolated CI database.
    with store.pool.connection() as db:
        db.execute("""ALTER TABLE accounts ADD CONSTRAINT ci_credit_fault
                      CHECK (name <> 'A102' OR balance <= 500000)""")
    try:
        try:
            store.post("rollback", dict(sender="A101", recipient="A102", amount=1))
        except CheckViolation:
            pass
        else:
            raise AssertionError("credit fault did not fire")
        state = call("/api/state")[1]
        assert state["count"] == 0 and state["reconciled"]
    finally:
        with store.pool.connection() as db:
            db.execute("ALTER TABLE accounts DROP CONSTRAINT ci_credit_fault")
    assert [a["balance"] for a in state["accounts"]] == [1000000, 500000, 250000]
    assert call("/api/audit") == (200, [])
    passed(5, "Failed credit rolls back debit, receipt and audit")
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(post, ["same-key"] * 12))
        assert sorted(s for s, _ in results) == [200] * 11 + [201], results
        tid, = {r["id"] for _, r in results}
        assert all("request_key" not in row for _, row in results)
        assert call("/api/state")[1]["count"] == 1
        passed(1, "Duplicate payment prevention across twelve requests")
        status, replay = post("same-key")
        assert status == 200 and replay["id"] == tid
        assert post("same-key", amount=1)[0] == 409
        passed(4, "Idempotent retry and conflicting key rejection")
        assert post("invalid", amount=True)[0] == 400
        before = call("/api/state")
        assert post("broke", amount=2000000) == (409, {"error": "Insufficient funds"})
        assert call("/api/state") == before
        passed(3, "Insufficient funds without side effects")
        assert post("absent", sender="A999")[0] == 404
        query = {"query": "query($id:ID!){transfer(id:$id){amount sender}}",
                 "variables": {"id": str(tid)}}
        assert call("/graphql", query)[1] == {"data": {"transfer": {"amount": "12500", "sender": "A101"}}}
        with grpc.insecure_channel("localhost:50051") as channel:
            stub = bank_pb2_grpc.LedgerStub(channel)
            receipt = stub.GetTransfer(bank_pb2.Lookup(id=tid), timeout=5)
            assert receipt.amount == 12500 and receipt.recipient == "A102"
        reverse = lambda key: call("/api/transfers", {"reversal_of": tid}, key)[0]
        assert sorted(pool.map(reverse, ["r1", "r2"])) == [201, 409]
        after = call("/api/state")[1]
        assert [a["balance"] for a in after["accounts"]] == [1000000, 500000, 250000]
        reversal, original = after["recent"]
        assert reversal["reversal_of"] == tid and original["reversed_by"] == reversal["id"]
        passed(6, "Single compensating reversal under contention")
        cash = lambda k: post(k, amount=800000)[0]
        assert sorted(pool.map(cash, ["big1", "big2"])) == [201, 409]
        passed(2, "Concurrent withdrawals cannot overdraw the source")
    state = call("/api/state")[1]
    assert state["reconciled"] and state["count"] == 3
    assert [a["balance"] for a in state["accounts"]] == [200000, 1300000, 250000]
    with store.pool.connection() as db:
        assert db.execute("SELECT count(*) AS n FROM outbox WHERE sent IS NULL").fetchone()["n"] == 3
        assert not db.execute("SELECT 1 FROM posting_projection").fetchone()
        assert db.execute("SELECT count(*) AS n FROM entries").fetchone()["n"] == 6
    # Deliberately damage a signed leg and prove reconciliation detects it.
    try:
        with store.pool.connection() as db:
            db.execute("UPDATE entries SET delta=delta+1 WHERE transfer_id=%s AND account='A101'", (tid,))
        damaged = call("/api/state")[1]
        assert not damaged["reconciled"] and damaged["broken"] == [tid]
        assert damaged["accounts"][0]["drift"] == -1
    finally:
        with store.pool.connection() as db:
            db.execute("UPDATE entries SET delta=-12500 WHERE transfer_id=%s AND account='A101'", (tid,))
    assert call("/api/state")[1] == state
    passed(7, "Double-entry balance reconciliation detects and clears a damaged leg")
    check_audit(state)


def await_projection(expected, duplicate=None, previous=0):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with store.pool.connection() as db:
            rows = db.execute("SELECT * FROM posting_projection").fetchall()
            pending = db.execute("SELECT 1 FROM outbox WHERE sent IS NULL").fetchone()
        actual = {r["transfer_id"]: (r["amount"], r["reversal_of"]) for r in rows}
        if actual == expected and not pending:
            counts = {r["transfer_id"]: r["deliveries"] for r in rows}
            if duplicate is None or counts[duplicate] > previous:
                return counts
        time.sleep(0.25)
    raise AssertionError("Projection failed to converge or duplicate was not consumed")


def recover():
    store.start()
    state = call("/api/state")[1]
    receipts = {r["id"]: (r["amount"], r["reversal_of"]) for r in state["recent"]}
    assert state["reconciled"] and len(receipts) == 3
    status, retry = post("same-key")
    assert status == 200 and retry["id"] in receipts
    assert call("/api/state")[1] == state
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BROKERS"],
                         "group.id": str(uuid.uuid4()), "auto.offset.reset": "earliest"})
    consumer.subscribe(["bank.postings.v1"])
    expected = {r["id"]: r["amount"] for r in call("/api/state")[1]["recent"]}
    assert len(expected) == 3
    deadline = time.monotonic() + 75
    observed = {}
    try:
        while observed != expected and time.monotonic() < deadline:
            msg = consumer.poll(1)
            if msg and not msg.error():
                event = json.loads(msg.value())
                assert int(msg.key()) == event["id"]
                observed[event["id"]] = event["amount"]
                if event["id"] == retry["id"]:
                    original = msg.value()
        assert observed == expected, observed
    finally:
        consumer.close()
    passed(10, "API restart preserves keys and restarted worker drains pending postings")
    counts = await_projection(receipts)
    passed(9, "Asynchronous projection converges to committed transfers")
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BROKERS"]})
    errors = []
    tid = retry["id"]
    producer.produce("bank.postings.v1", key=str(tid), value=original,
                     on_delivery=lambda error, _: errors.append(error))
    assert producer.flush(20) == 0 and errors == [None]
    await_projection(receipts, tid, counts[tid])
    assert call("/api/state")[1] == state
    assert len(call("/api/audit")[1]) == 3
    passed(8, "Duplicate Kafka record consumed without duplicate financial effects")


if __name__ == "__main__":
    import sys
    {"exercise": exercise, "recover": recover}[sys.argv[1]]()
