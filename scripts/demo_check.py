"""Verify loopback endpoints belong to this demo before sending test traffic."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import time
from urllib.error import HTTPError
import uuid

import docker
import psycopg

from fraudwatch_ml.benchmark_replay import post_transaction
from fraudwatch_ml.model_integrity import verify_portable_model_digest

API = "http://127.0.0.1:8080/v1/transactions"
DSN = "postgres://fraudwatch:fraudwatch_dev@127.0.0.1:5434/fraudwatch?sslmode=disable"


def demo_services():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"fwdemo-[a-f0-9]{16}", project):
        raise RuntimeError("Use the demo Make targets")
    services = {
        container.labels["com.docker.compose.service"]: container
        for container in docker.from_env().containers.list(
            filters={"label": f"com.docker.compose.project={project}"}
        )
    }
    for service, port in (("postgres", 5434), ("kafka", 9092), ("ingestion", 8080),
                          ("scoring", 9101), ("labels", 9102)):
        container_port = 5432 if service == "postgres" else port
        if service not in services or not any(
            mapping["HostIp"] == "127.0.0.1" and mapping["HostPort"] == str(port)
            for mapping in services[service].ports.get(f"{container_port}/tcp") or []
        ):
            raise RuntimeError(f"Port {port} does not belong to the demo {service}")
    return services


def fixture_digest():
    bundle = Path("artifacts/candidate-model")
    manifest = json.loads((bundle / "manifest.json").read_text())
    if manifest.get("ci_fixture") is not True:
        raise RuntimeError("Demo requires the synthetic fixture")
    return verify_portable_model_digest(bundle, manifest)


def event():
    key = f"demo-{uuid.uuid4().hex}"
    return dict(transaction_id=key, terminal_id=key, customer_id="demo", amount=17.25,
                occurred_at=datetime.now(timezone.utc).isoformat())


def wait_for_decision(transaction_id, digest, timeout=60):
    deadline = time.monotonic() + timeout
    with psycopg.connect(DSN, autocommit=True, connect_timeout=5) as conn:
        while True:
            rows = conn.execute(
                """SELECT o.delivered_at, d.fraud_score, d.model_digest, v.transaction_id
                   FROM transactions t
                   JOIN outbox_events o USING (transaction_id)
                   JOIN fraud_decisions d USING (transaction_id)
                   JOIN fraud_decision_versions v USING (transaction_id)
                   WHERE t.transaction_id = %s""", (transaction_id,)
            ).fetchall()
            if rows and rows[0][0] is not None:
                if len(rows) != 1 or rows[0][2] != digest:
                    raise RuntimeError("Unexpected decision count or model digest")
                return rows[0][1]
            if time.monotonic() > deadline:
                raise TimeoutError(f"Missing delivered decision for {transaction_id}")
            time.sleep(0.1)


def check():
    demo_services()
    digest = fixture_digest()
    tx = event()
    if post_transaction(API, tx, 8):
        raise RuntimeError("Fresh transaction treated as duplicate")
    print(f"202 accepted  {tx['transaction_id']}")
    if not post_transaction(API, tx, 8):
        raise RuntimeError("Duplicate transaction accepted twice")
    print("202 retry     duplicate=true")
    try:
        post_transaction(API, dict(tx, amount=99), 8)
    except RuntimeError as exc:
        if not isinstance(exc.__cause__, HTTPError) or exc.__cause__.code != 409:
            raise
        if '"code":"transaction_id_reused"' not in str(exc):
            raise RuntimeError("Missing conflict code") from exc
        print("409 conflict  transaction_id_reused")
    else:
        raise RuntimeError("Changed payload accepted")
    score = wait_for_decision(tx["transaction_id"], digest)
    print(f"Outbox delivered, 1 decision, 1 version, synthetic score={score:.6f}")
    print(f"Model {digest}")


if __name__ == "__main__":
    check()
