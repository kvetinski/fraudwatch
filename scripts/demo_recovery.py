"""Interrupt only services verified to belong to a disposable demo project."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from confluent_kafka import Consumer, Producer, TopicPartition
import psycopg

from demo_check import API, DSN, demo_services, event, fixture_digest, wait_for_decision
from fraudwatch_ml.benchmark_replay import post_transaction


def require(value, description):
    if not value:
        raise RuntimeError(description)


def ready(port=8080, expected=200):
    for _ in range(120):
        try:
            with urlopen(f"http://127.0.0.1:{port}/readyz", timeout=3) as response:
                status = response.status
        except HTTPError as exc:
            status = exc.code
        except OSError:
            status = None
        if status == expected:
            return
        time.sleep(0.5)
    raise TimeoutError(f"Port {port} readiness never reached {expected}")


@contextmanager
def stopped(container):
    try:
        container.stop(timeout=60)
        yield
    finally:
        container.start()


def outage(name, container, digest):
    tx = event()
    key = tx["transaction_id"]
    print(f"Stopping {name} for {key}", flush=True)
    with stopped(container):
        if name == "postgres":
            ready(expected=503)
            try:
                post_transaction(API, tx, 8)
            except RuntimeError as exc:
                if not isinstance(exc.__cause__, HTTPError) or exc.__cause__.code != 503:
                    raise
            else:
                raise RuntimeError("Accepted a request without PostgreSQL")
        else:
            ready()
            require(not post_transaction(API, tx, 8), "Unexpected duplicate")
            with psycopg.connect(DSN, autocommit=True) as conn:
                for _ in range(50):
                    row = conn.execute(
                        """SELECT delivered_at IS NOT NULL, d.transaction_id
                           FROM outbox_events LEFT JOIN fraud_decisions d USING (transaction_id)
                           WHERE outbox_events.transaction_id = %s""", (key,),
                    ).fetchone()
                    if row == (name == "scoring", None):
                        break
                    time.sleep(0.2)
                else:
                    raise RuntimeError(f"Unexpected delivery/decision state {row}")
    ready()
    if name == "postgres":
        require(not post_transaction(API, tx, 8), "Rejected transaction had persisted")
    ready(9101)
    ready(9102)
    wait_for_decision(key, digest)
    print(f"{name} recovered with one decision and version", flush=True)


def label_recovery(key):
    topic = "fraud-labels.v1"
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True})
    sent = []

    def delivered(error, message):
        if error:
            raise RuntimeError(str(error))
        sent.append((message.partition(), message.offset()))

    label = dict(transaction_id=key, fraud_label=1, observed_at="2026-01-08T00:00:00Z")
    for data in (b"{", json.dumps(label).encode()):
        producer.produce(topic, key=key.encode(), value=data, on_delivery=delivered)
    require(producer.flush(15) == 0, "Label publication timed out")
    (partition, invalid), valid = sent
    require(valid == (partition, invalid + 1), "Expected consecutive offsets")
    consumer = Consumer({"bootstrap.servers": "127.0.0.1:9092",
                         "group.id": "fraudwatch-labels-v1", "enable.auto.commit": False})
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            for _ in range(100):
                position = consumer.committed([TopicPartition(topic, partition)], timeout=5)[0]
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


def main():
    services = demo_services()
    digest = fixture_digest()
    for name in ("scoring", "kafka", "postgres"):
        outage(name, services[name], digest)
    tx = dict(event(), occurred_at="2026-01-01T00:00:00Z")
    require(not post_transaction(API, tx, 8), "Unexpected duplicate")
    wait_for_decision(tx["transaction_id"], digest)
    label_recovery(tx["transaction_id"])
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([sys.executable, Path("scripts/smoke_quarantine_lifecycle.py")],
                       env=dict(os.environ, TMPDIR=tmp), check=True, timeout=180)


if __name__ == "__main__":
    main()
