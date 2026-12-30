"""Exercise the database/offset boundary and live rebalances on the demo."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
import subprocess
import sys
import time
import uuid

from confluent_kafka.admin import AdminClient
from prometheus_client.parser import text_string_to_metric_families
import psycopg
from urllib.request import urlopen

from demo_benchmark import ScoringLag, integrity, offsets, records, safety_counts
from demo_check import API, DSN, demo_services, event, fixture_digest, wait_for_decision
from demo_recovery import ready, require, stopped
from fraudwatch_ml.benchmark_replay import post_transaction


# Replace the commit function only in the throwaway child. It runs immediately
# after persist_scoring_partition_batch returns from its database transaction.
CRASH = """
import os
from services.scoring import worker
def interrupt_before_commit(consumer, results):
    os._exit(73)
worker.commit_partition_batch = interrupt_before_commit
worker.main()
"""


@contextmanager
def extra_worker(*args):
    env = dict(os.environ, KAFKA_BROKERS="127.0.0.1:9092",
               KAFKA_GROUP_ID="fraudwatch-scoring-v1", KAFKA_TOPIC="transactions.v1",
               DATABASE_URL=DSN, FRAUDWATCH_METRICS_ENABLED="0",
               FRAUDWATCH_MODEL_DIR="artifacts/candidate-model")
    with subprocess.Popen([sys.executable, *args], env=env) as worker:
        try:
            yield worker
        finally:
            if worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    worker.kill()


def wait_drained(expected):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            current = offsets()
        except ScoringLag:
            pass
        else:
            # Zero Kafka lag can precede publication of the final outbox batch.
            total = sum(current.values())
            if total == expected:
                return
            if total > expected:
                raise RuntimeError(f"Expected {expected} committed records, saw {total}")
        time.sleep(0.5)
    raise TimeoutError("Group did not catch up")


def crash(container, digest):
    initial = offsets()
    tx = event()
    key = tx["transaction_id"]
    with stopped(container):
        require(not post_transaction(API, tx, 8), "Unexpected duplicate")
        with extra_worker("-c", CRASH) as worker:
            require(worker.wait(timeout=90) == 73, "Child failed before the crash boundary")
        # Query through a separate connection while the regular worker is down.
        wait_for_decision(key, digest)
        try:
            offsets()
        except ScoringLag:
            pass
        else:
            raise RuntimeError("Crash did not leave the offset outstanding")
        print("Decision committed with the Kafka offset still outstanding", flush=True)
    ready(9101)
    wait_drained(sum(initial.values()) + 1)
    wait_for_decision(key, digest)
    with urlopen("http://127.0.0.1:9101/metrics", timeout=3) as response:
        families = text_string_to_metric_families(response.read().decode())
        duplicate, = [s.value for family in families for s in family.samples
                      if s.name == "fraudwatch_scoring_events_total"
                      and s.labels["outcome"] == "duplicate"]
    require(duplicate == 1, f"Expected exactly one redelivery, saw {duplicate}")
    print("Redelivery acknowledged with one decision and one version", flush=True)


def wait_assignment(admin, size):
    group = "fraudwatch-scoring-v1"
    for _ in range(90):
        description = admin.describe_consumer_groups([group], request_timeout=5)[group].result()
        assignments = [m.assignment.topic_partitions for m in description.members]
        if len(assignments) == size and all(assignments) and sum(map(len, assignments)) == 3:
            return
        time.sleep(0.5)
    raise TimeoutError(f"Expected {size} active members sharing three partitions")


def rebalance(conn, digest):
    prefix = f"rebalance-{uuid.uuid4().hex[:12]}"
    admin = AdminClient({"bootstrap.servers": "127.0.0.1:9092"})
    initial = offsets()
    wait_assignment(admin, 1)

    def submit():
        start = time.monotonic()
        for index, record in enumerate(records(prefix, 3000)):
            time.sleep(max(0, start + index / 100 - time.monotonic()))
            require(not post_transaction(API, record.transaction, 8), "Unexpected duplicate")

    with ThreadPoolExecutor(max_workers=1) as pool:
        traffic = pool.submit(submit)
        with extra_worker("services/scoring/worker.py") as worker:
            wait_assignment(admin, 2)
            print("Two live workers share three partitions", flush=True)
            time.sleep(3)
            require(not traffic.done(), "Rebalance missed the load window")
            start = time.monotonic()
            worker.terminate()
            require(worker.wait(timeout=60) == 0, "Worker failed to drain on SIGTERM")
            print(f"SIGTERM shutdown took {time.monotonic() - start:.2f}s", flush=True)
        wait_assignment(admin, 1)
        traffic.result()
    wait_drained(sum(initial.values()) + 3000)
    print(integrity(conn, prefix, digest, 3000))


def main():
    services = demo_services()
    digest = fixture_digest()
    with psycopg.connect(DSN, autocommit=True) as conn:
        baseline = safety_counts(conn)
        crash(services["scoring"], digest)
        rebalance(conn, digest)
        require(safety_counts(conn) == baseline, "Unexpected quarantine or terminal block")


if __name__ == "__main__":
    main()
