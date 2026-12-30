"""Run isolated replica samples and the v2 historical evaluation on a fresh stack."""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import urlopen

import psycopg

from fraudwatch_ml.benchmark_replay import atomic_write_json, validate_run_id

if __package__:
    from . import evaluate_replay as evaluator
else:
    import evaluate_replay as evaluator


def healthy(port):
    try:
        with urlopen(f"http://127.0.0.1:{port}/readyz", timeout=2) as response:
            return response.status == 200
    except OSError:
        return False


@contextmanager
def workers(replicas):
    """Start fresh processes per measurement so histogram counts are run-local."""
    processes = {}
    try:
        for index in range(1, replicas + 1):
            for name, port, key in (
                ("worker", 9200 + index, "FRAUDWATCH_SCORING_METRICS_PORT"),
                ("label_worker", 9300 + index, "FRAUDWATCH_LABEL_METRICS_PORT"),
            ):
                processes[port] = subprocess.Popen(
                    [sys.executable, f"services/scoring/{name}.py"],
                    env={**os.environ, key: str(port)},
                )
        deadline = time.monotonic() + 180
        while True:
            if any(p.poll() is not None for p in processes.values()):
                raise RuntimeError("Worker failed during startup")
            if all(healthy(port) for port in processes):
                break
            if time.monotonic() > deadline:
                raise TimeoutError("Timed out waiting for worker assignments")
            time.sleep(1)
        yield [f"http://127.0.0.1:{9200 + i}/metrics" for i in range(1, replicas + 1)]
        if any(p.poll() is not None for p in processes.values()):
            raise RuntimeError("Worker exited during a measurement")
    finally:
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 60
        for process in processes.values():
            try:
                process.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def replay(run_id, urls, *, days, limit):
    args = [sys.executable, "scripts/replay_dataset.py", "--run-id", run_id,
            "--mode", "kafka", "--days", str(days), "--per-day", str(limit),
            "--timeout", "900"]
    for url in urls:
        args.extend(["--scoring-metrics-url", url])
    subprocess.run(args, check=True)
    return Path("artifacts/replays") / run_id / "manifest.json"


def compare_samples(paths):
    samples = [evaluator.load_manifest(path) for path in paths]
    # With no full replay, use the first sample as the reference for the
    # model, schema, topic and input mode. Compare all three sets of decisions.
    with psycopg.connect(os.getenv("DATABASE_URL", evaluator.DEFAULT_DATABASE_URL)) as conn:
        report = evaluator.compare_scaling_runs(conn, samples, samples[0])
    config = samples[0]["configuration"]
    report["model"] = {key: config["model"][key] for key in ("reference", "digest")}
    output = paths[0].with_name("scaling.json")
    atomic_write_json(output, report)
    print(f"Verified identical features and scores across all three samples. Saved {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--samples-only", action="store_true")
    args = parser.parse_args()
    full = validate_run_id(f"{args.prefix}-full")
    samples = [validate_run_id(f"{args.prefix}-scale-{n}") for n in (1, 2, 3)]
    for name in [*samples, full]:
        if (Path("artifacts/replays") / name).exists():
            parser.error(f"Measurement {name} already exists. Use a fresh prefix.")
    manifests = []
    for replicas, name in enumerate(samples, 1):
        with workers(replicas) as urls:
            manifests.append(replay(name, urls, days=9, limit=1000))
    if args.samples_only:
        compare_samples(manifests)
        print("The full evaluation was not requested.")
        return
    with workers(3) as urls:
        replay(full, urls, days=183, limit=0)
        command = [sys.executable, "scripts/evaluate_replay.py", "--run-id", full]
        for url in urls:
            command.extend(["--metrics-url", url])
        for path in manifests:
            command.extend(["--scaling-manifest", path])
        subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
