"""Send a malformed and valid label to one partition in a disposable stack."""

from datetime import timedelta
import json
import os
import sys
import time

from confluent_kafka import Consumer, Producer, TopicPartition
import psycopg


def require(value, description):
    if not value:
        raise RuntimeError(description)


def label_recovery(key, dsn, brokers):
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        occurred, = conn.execute(
            "SELECT occurred_at FROM scored_transactions WHERE transaction_id = %s", (key,)
        ).fetchone()
    observed_at = (occurred + timedelta(days=7)).isoformat()
    topic = "fraud-labels.v1"
    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True})
    sent = []

    def delivered(error, message):
        if error:
            raise RuntimeError(str(error))
        sent.append((message.partition(), message.offset()))

    label = dict(transaction_id=key, fraud_label=1, observed_at=observed_at)
    for data in (b"{", json.dumps(label).encode()):
        producer.produce(topic, key=key.encode(), value=data, on_delivery=delivered)
    require(producer.flush(15) == 0, "Label publication timed out")
    (partition, invalid), valid = sent
    require(valid == (partition, invalid + 1), "Expected consecutive offsets")
    consumer = Consumer({"bootstrap.servers": brokers,
                         "group.id": "fraudwatch-labels-v1", "enable.auto.commit": False})
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
            for _ in range(100):
                position = consumer.committed([TopicPartition(topic, partition)], timeout=5)[0]
                if position.error:
                    raise RuntimeError(str(position.error))
                if position.offset > valid[1]:
                    row = conn.execute(
                        """SELECT (SELECT count(*) FROM event_quarantine WHERE source_topic = %s
                               AND source_partition = %s AND source_offset = %s),
                               f.fraud_label, s.fraud_label
                           FROM fraud_labels f JOIN scored_transactions s USING (transaction_id)
                           WHERE f.transaction_id = %s""", (topic, partition, invalid, key),
                    ).fetchone()
                    require(row == (1, 1, 1), "Missing quarantine or projected label")
                    print(f"Label partition {partition} advanced past offsets {invalid} and {valid[1]}")
                    return
                time.sleep(0.2)
        raise TimeoutError("Consumer did not advance past the bad label")
    finally:
        consumer.close()


if __name__ == "__main__":
    label_recovery(sys.argv[1], os.environ["DATABASE_URL"], os.environ["KAFKA_BROKERS"])
