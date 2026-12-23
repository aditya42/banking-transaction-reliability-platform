"""Run inside the API container against a fresh Compose stack."""
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc
from psycopg.errors import CheckViolation
from confluent_kafka import Consumer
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
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(post, ["same-key"] * 12))
        assert sorted(s for s, _ in results) == [200] * 11 + [201], results
        tid, = {r["id"] for _, r in results}
        assert post("same-key", amount=1)[0] == 409
        assert post("invalid", amount=True)[0] == 400
        assert post("broke", amount=2000000)[0] == 409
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
        cash = lambda k: post(k, amount=800000)[0]
        assert sorted(pool.map(cash, ["big1", "big2"])) == [201, 409]
    state = call("/api/state")[1]
    assert state["reconciled"] and state["count"] == 3
    assert [a["balance"] for a in state["accounts"]] == [200000, 1300000, 250000]
    with store.pool.connection() as db:
        assert db.execute("SELECT count(*) AS n FROM outbox WHERE sent IS NULL").fetchone()["n"] == 3
    print("Postings, retries, conflicts, double spend, cross-protocol reads and pending events passed")


def recover():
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
        assert observed == expected, observed
    finally:
        consumer.close()
    print("Kafka delivered all three committed transfers after worker recovery")


if __name__ == "__main__":
    import sys
    {"exercise": exercise, "recover": recover}[sys.argv[1]]()
