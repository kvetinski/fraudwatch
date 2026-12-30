"""Interrupt only services verified to belong to a disposable demo project."""

from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import urlopen

import psycopg

from check_label_recovery import label_recovery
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


def main():
    services = demo_services()
    digest = fixture_digest()
    for name in ("scoring", "kafka", "postgres"):
        outage(name, services[name], digest)
    tx = dict(event(), occurred_at="2026-01-01T00:00:00Z")
    require(not post_transaction(API, tx, 8), "Unexpected duplicate")
    wait_for_decision(tx["transaction_id"], digest)
    label_recovery(tx["transaction_id"], DSN, "127.0.0.1:9092")
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([sys.executable, Path("scripts/smoke_quarantine_lifecycle.py")],
                       env=dict(os.environ, TMPDIR=tmp), check=True, timeout=180)


if __name__ == "__main__":
    main()
