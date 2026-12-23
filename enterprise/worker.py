"""At-least-once publisher. Consumers deduplicate by transfer ID."""
import json
import logging
import os
import time

from confluent_kafka import Producer
import store


def publish_one(producer):
    with store.pool.connection() as db:
        row = db.execute("""SELECT t.id,t.amount,t.sender,t.recipient,t.reversal_of
            FROM outbox o JOIN transfers t ON o.transfer_id=t.id
            WHERE sent IS NULL ORDER BY t.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED""").fetchone()
        if not row:
            return False
        errors = []
        producer.produce("bank.postings.v1", key=str(row["id"]), value=json.dumps(row),
                         on_delivery=lambda error, _: errors.append(error))
        if producer.flush(12) or errors != [None]:
            raise RuntimeError("Kafka did not acknowledge posting")
        db.execute("UPDATE outbox SET sent=now() WHERE transfer_id=%s", (row["id"],))
        return True


if __name__ == "__main__":
    store.start()
    broker = Producer({"bootstrap.servers": os.environ["KAFKA_BROKERS"],
                       "enable.idempotence": True, "message.timeout.ms": 10000})
    while True:
        try:
            if not publish_one(broker):
                time.sleep(0.25)
        except Exception:
            logging.exception("Publication deferred")
            time.sleep(2)
