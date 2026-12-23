"""Kafka receipt projection. Persist the business effect before committing offsets."""
import json
import os

from confluent_kafka import Consumer, KafkaException

import store


def project(message):
    event = json.loads(message.value())
    if message.key() != str(event["id"]).encode():
        raise ValueError("Posting key mismatch")
    with store.pool.connection() as db:
        result = db.execute("""
            INSERT INTO posting_projection AS p (transfer_id, amount, reversal_of)
            VALUES (%s,%s,%s)
            ON CONFLICT (transfer_id) DO UPDATE SET deliveries=p.deliveries+1
            WHERE p.amount=excluded.amount AND p.reversal_of IS NOT DISTINCT FROM excluded.reversal_of
            """, (event["id"], event["amount"], event["reversal_of"]))
        if not result.rowcount:
            raise ValueError("Conflicting posting for existing transfer")


if __name__ == "__main__":
    store.start()
    consumer = Consumer({"bootstrap.servers": os.environ["KAFKA_BROKERS"],
                         "group.id": "bank-receipts-v1", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False})
    consumer.subscribe(["bank.postings.v1"])
    try:
        while True:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            project(msg)
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
