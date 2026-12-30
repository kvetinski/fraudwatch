"""Bounded, synthetic HTTP load for an isolated demo. No historical model claims."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import platform
import subprocess
from threading import Event, Lock, Thread
import time
from urllib.request import urlopen
import uuid

from confluent_kafka import Consumer, TopicPartition
import docker
import numpy as np
from prometheus_client.parser import text_string_to_metric_families
import psycopg

from demo_check import API, DSN, demo_services, fixture_digest
from evaluate_replay import histogram_quantile
from fraudwatch_ml.benchmark_replay import ReplayRecord, post_transaction, submit_http_records

clock = time.monotonic
POLL_SECONDS = 0.05
CONCURRENCY = 8


class ScoringLag(RuntimeError):
    """The scoring group has not caught up to the high watermark."""


def records(prefix, count):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for i in range(count):
        at = start + timedelta(seconds=i)
        yield ReplayRecord(dict(
            transaction_id=f"{prefix}-{i}", customer_id=str(i % 200),
            terminal_id=f"{prefix}-{i % 128}", amount=1 + (i % 4000) / 100,
            occurred_at=at.isoformat(),
        ), 0, at)


def buckets():
    with urlopen("http://127.0.0.1:9101/metrics", timeout=5) as response:
        families = text_string_to_metric_families(response.read().decode())
        return {
            float(sample.labels["le"]): sample.value
            for family in families for sample in family.samples
            if sample.name == "fraudwatch_scoring_stage_seconds_bucket"
            and sample.labels["stage"] == "total"
        }


def offsets():
    consumer = Consumer({"bootstrap.servers": "127.0.0.1:9092",
                         "group.id": "fraudwatch-scoring-v1", "enable.auto.commit": False})
    try:
        topic = "transactions.v1"
        partitions = consumer.list_topics(topic, timeout=5).topics[topic].partitions
        if len(partitions) != 3:
            raise RuntimeError("Expected three partitions")
        result = {}
        for tp in consumer.committed([TopicPartition(topic, i) for i in partitions], timeout=5):
            low, high = consumer.get_watermark_offsets(tp, timeout=5)
            if tp.error:
                raise RuntimeError(f"Could not read offset at {tp}: {tp.error}")
            if (tp.offset if tp.offset >= 0 else low) != high:
                raise ScoringLag(f"Unexpected scoring lag at {tp} (end {high})")
            result[tp.partition] = high
        return result
    finally:
        consumer.close()


def observe(started, count, lock, stop):
    visible = {}
    with psycopg.connect(DSN, autocommit=True, connect_timeout=5) as conn:
        while not stop.is_set():
            with lock:
                pending = started.keys() - visible.keys()
            if pending:
                rows = conn.execute(
                    "SELECT transaction_id FROM fraud_decisions WHERE transaction_id = ANY(%s)",
                    (list(pending),),
                ).fetchall()
                now = clock()
                visible.update((row[0], now) for row in rows)
                if len(visible) == count:
                    return visible
            stop.wait(POLL_SECONDS)
    raise TimeoutError("Some decisions never became visible")


def collect_stats(container, readings, stop):
    for sample in container.stats(stream=True, decode=True):
        if stop.is_set():
            return
        if "usage" in sample["memory_stats"]:
            readings.append((clock(), sample["cpu_stats"]["cpu_usage"]["total_usage"],
                             sample["memory_stats"]["usage"] / 2**20))


def resources(stats, start, end):
    by_service = {}
    stack = defaultdict(dict)
    for name, samples in stats.items():
        rows = [row for row in samples.copy() if start <= row[0] <= end]
        if len(rows) < 3:
            raise RuntimeError(f"Insufficient Docker samples for {name}")
        cores = []
        for previous, current in zip(rows, rows[1:]):
            cpu = (current[1] - previous[1]) / 1e9 / (current[0] - previous[0])
            cores.append(cpu)
            stack[round(current[0] - start)][name] = (cpu, current[2])
        by_service[name] = {
            "samples": len(rows),
            "mean_cores": round((rows[-1][1] - rows[0][1]) / 1e9 / (rows[-1][0] - rows[0][0]), 3),
            "peak_cores": round(max(cores), 3),
            "mean_mib": round(float(np.mean([r[2] for r in rows])), 2),
            "peak_mib": round(max(r[2] for r in rows), 2),
        }
    simultaneous = [np.sum(list(row.values()), axis=0) for row in stack.values()
                    if len(row) == len(stats)]
    if not simultaneous:
        raise RuntimeError("No complete stack samples")
    return {"containers": by_service, "stack_samples": len(simultaneous),
            "stack_peak_cores": round(float(max(row[0] for row in simultaneous)), 3),
            "stack_peak_mib": round(float(max(row[1] for row in simultaneous)), 2),
            "stack_mean_cores": round(sum(s["mean_cores"] for s in by_service.values()), 3)}


def integrity(conn, prefix, digest, count):
    row = conn.execute("""
        SELECT count(*), count(o.delivered_at), count(d.transaction_id),
               count(v.transaction_id), count(*) FILTER (WHERE d.model_digest = %s)
        FROM transactions t
        LEFT JOIN outbox_events o USING (transaction_id)
        LEFT JOIN fraud_decisions d USING (transaction_id)
        LEFT JOIN fraud_decision_versions v USING (transaction_id)
        WHERE t.transaction_id LIKE %s
    """, (digest, prefix + "-%")).fetchone()
    if row != (count,) * 5:
        raise RuntimeError(f"Unexpected transaction, outbox, decision, version or digest counts {row}")
    return dict(zip(("transactions", "delivered", "decisions", "versions", "matching_digest"), row))


def safety_counts(conn):
    return conn.execute(
        "SELECT (SELECT count(*) FROM event_quarantine), (SELECT count(*) FROM terminal_order_blocks)"
    ).fetchone()


def measure(conn, digest, count, rate, stats):
    prefix = "load-" + uuid.uuid4().hex[:12]
    batch = list(records(prefix, count))
    starting_offsets = offsets()
    baseline = safety_counts(conn)
    before = buckets()
    started, received = {}, {}
    lock, stop = Lock(), Event()

    def send(url, tx, timeout):
        key = tx["transaction_id"]
        if rate:
            index = int(key.rsplit("-", 1)[1])
            time.sleep(max(0, epoch + index / rate - clock()))
        with lock:
            started[key] = clock()
        duplicate = post_transaction(url, tx, timeout)
        received[key] = clock()
        return duplicate

    timestamp = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(max_workers=1) as pool:
        observations = pool.submit(observe, started, count, lock, stop)
        epoch = clock()
        try:
            outcome = submit_http_records(batch, api_url=API, concurrency=CONCURRENCY,
                                          timeout=10, sender=send)
            if outcome["accepted_new"] != count:
                raise RuntimeError(f"Unexpected duplicate {outcome}")
            visible = observations.result(timeout=120)
        finally:
            stop.set()
    first, last = min(started.values()), max(visible.values())
    deadline = clock() + 20
    while True:
        after = buckets()
        delta = {key: value - before.get(key, 0) for key, value in after.items()}
        if delta[float("inf")] == count and min(delta.values()) >= 0:
            break
        if clock() > deadline:
            raise RuntimeError("Histogram sample count differs from the request count")
        time.sleep(0.1)
    ends = offsets()
    advanced = sum(ends[p] - starting_offsets[p] for p in ends)
    if advanced != count or safety_counts(conn) != baseline:
        raise RuntimeError("Unexpected offset movement, quarantine or terminal block")
    checks = integrity(conn, prefix, digest, count)

    def quantiles(times):
        millis = [1000 * (times[key] - value) for key, value in started.items()]
        return np.round(np.percentile(millis, [95, 99]), 3).tolist()

    return {
        "started_utc": timestamp, "target_http_per_s": rate, "events": count,
        "submit_seconds": round(max(received.values()) - first, 6),
        "through_last_decision_seconds": round(last - first, 6),
        "accepted_per_s": round(count / (max(received.values()) - first), 2),
        "decisions_per_s": round(count / (last - first), 2),
        "http_ms_p95_p99": quantiles(received), "visible_ms_p95_p99": quantiles(visible),
        "scoring_ms_p95_p99": [
            round(1000 * histogram_quantile(delta, p), 3) for p in (0.95, 0.99)
        ],
        "checks": dict(checks, advanced_offsets=advanced, final_lag=0,
                       http_errors=0, new_quarantine=0, new_blocks=0),
        "usage": resources(stats, first, last) if stats else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="Exercise checks with a 10-second sample")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    digest = fixture_digest()
    services = demo_services()
    info = docker.from_env().info()
    seconds, repeats, warmup = (10, 1, 5) if args.quick else (300, 3, 30)
    cpu = next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
               if line.startswith("model name")), platform.machine())
    report = {
        "scope": "synthetic logistic regression, no labels, 1 scoring worker, 3 partitions",
        "app_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "runner_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True,
                                                 cwd=Path(__file__).resolve().parent).strip(),
        "model_digest": digest, "os": platform.system(), "architecture": platform.machine(),
        "cpu": cpu, "logical_cpus": info["NCPU"], "ram_bytes": info["MemTotal"],
        "engine": info["ServerVersion"],
        "compose": subprocess.check_output(["docker", "compose", "version", "--short"], text=True).strip(),
        "warmup_seconds": warmup, "poll_delay_ms": POLL_SECONDS * 1000,
        "concurrency": CONCURRENCY, "terminals_per_run": 128, "steady": [],
    }
    stats = {name: [] for name in services}
    stop = Event()
    for name, container in services.items():
        Thread(target=collect_stats, args=(container, stats[name], stop), daemon=True).start()
    try:
        with psycopg.connect(DSN, autocommit=True) as conn:
            print(f"Warming up for {warmup}s", flush=True)
            measure(conn, digest, warmup * 100, 100, None)
            for index in range(repeats):
                print(f"Steady window {index + 1} of {repeats} ({seconds}s)", flush=True)
                run = measure(conn, digest, seconds * 100, 100, stats)
                report["steady"].append(run)
                print(f"Verified {run['events']} decisions at {run['decisions_per_s']}/s", flush=True)
            print("Uncapped burst", flush=True)
            report["burst"] = measure(conn, digest, 6000, None, stats)
    finally:
        stop.set()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Verified all windows. Results saved to {args.output}")


if __name__ == "__main__":
    main()
