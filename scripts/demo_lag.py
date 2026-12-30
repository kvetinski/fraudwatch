"""Produce an observable lag spike on the disposable demo without corrupting timings."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import time
import uuid

import psycopg

from demo_benchmark import API, DSN, integrity, offsets, post_transaction, records, safety_counts
from demo_check import demo_services, fixture_digest
from demo_recovery import ready, stopped


def lag_drill():
    services = demo_services()
    if "monitor" not in services:
        raise SystemExit("Start monitoring with make demo-obs before this drill")
    digest = fixture_digest()
    prefix = "lag-" + uuid.uuid4().hex[:12]
    before = offsets()
    with psycopg.connect(DSN, autocommit=True) as conn:
        baseline = safety_counts(conn)
        print("Traffic started", datetime.now(timezone.utc).isoformat(), flush=True)

        def stream():
            start = time.monotonic()
            for i, record in enumerate(records(prefix, 12000)):
                time.sleep(max(0, start + i / 100 - time.monotonic()))
                if post_transaction(API, record.transaction, 8):
                    raise RuntimeError("Unexpected duplicate")

        with ThreadPoolExecutor(max_workers=1) as pool:
            sending = pool.submit(stream)
            time.sleep(30)
            with stopped(services["scoring"]):
                print("Scoring paused", datetime.now(timezone.utc).isoformat(), flush=True)
                time.sleep(40)
                delivered, decided = conn.execute("""
                    SELECT count(o.delivered_at), count(d.transaction_id)
                    FROM outbox_events o LEFT JOIN fraud_decisions d USING (transaction_id)
                    WHERE o.transaction_id LIKE %s
                """, (prefix + "-%",)).fetchone()
                if delivered <= decided:
                    raise RuntimeError("No delivered backlog observed")
                print(f"Backlog: {delivered - decided} delivered without a decision", flush=True)
            print("Scoring restarted", datetime.now(timezone.utc).isoformat(), flush=True)
            ready(9101)
            sending.result()
        for _ in range(120):
            count = conn.execute(
                "SELECT count(*) FROM fraud_decisions WHERE transaction_id LIKE %s",
                (prefix + "-%",),
            ).fetchone()[0]
            if count == 12000:
                break
            time.sleep(0.5)
        time.sleep(2)
        after = offsets()
        if sum(after.values()) - sum(before.values()) != 12000 or safety_counts(conn) != baseline:
            raise RuntimeError("Offset or quarantine count mismatch")
        print(integrity(conn, prefix, digest, 12000))
        print("Lag drained", datetime.now(timezone.utc).isoformat())


if __name__ == "__main__":
    lag_drill()
