"""Manage an isolated checkout of HEAD for the synthetic Compose demo."""

import argparse
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".fraudwatch-demo"
CHECKOUT = STATE / "checkout"
MARKER = STATE / "project"
PORTS = (5434, 9092, 8080, 9101, 9102)
OBS_PORTS = (9103, 9090, 9093, 3100, 12345, 3000)


def check_ports(ports):
    for port in ports:
        with socket.socket() as sock:
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind(("127.0.0.1", port))
            except OSError as exc:
                raise SystemExit(f"Demo port {port} unavailable. Stop the conflicting service.") from exc


def project_name():
    if STATE.is_symlink() or CHECKOUT.is_symlink() or not MARKER.is_file():
        raise SystemExit("Missing demo marker or unexpected symlink. Refusing to use this directory.")
    name = MARKER.read_text().strip()
    if not re.fullmatch(r"fwdemo-[a-f0-9]{16}", name):
        raise SystemExit("Invalid demo marker")
    return name


def run(*args, **kwargs):
    subprocess.run(args, cwd=CHECKOUT, check=True, **kwargs)


def wait_ready(target, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        result = subprocess.run(
            ["make", target], cwd=CHECKOUT, capture_output=True, text=True, timeout=20
        )
        if not result.returncode:
            return
        if time.monotonic() >= deadline:
            raise SystemExit(f"{target} timed out. {result.stdout}{result.stderr}")
        time.sleep(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["up", "check", "obs", "down", "recovery", "benchmark", "quick", "lag", "redelivery"])
    args = parser.parse_args()
    started = time.monotonic()
    if sys.platform != "linux" or sys.version_info[:2] != (3, 12):
        raise SystemExit("Use Linux and Python 3.12, e.g. make demo PYTHON3=python3.12")
    for command in ("make", "git", "docker", "curl"):
        if not shutil.which(command):
            raise SystemExit(f"Missing prerequisite: {command}")
    subprocess.run(["docker", "compose", "version"], check=True)
    if not STATE.exists():
        if args.action == "down":
            return
        if args.action != "up":
            raise SystemExit("Start the demo with make demo")
        check_ports(PORTS)
        STATE.mkdir(mode=0o700)
        MARKER.write_text(f"fwdemo-{secrets.token_hex(8)}\n")
    project = project_name()
    # Never forward developer DB overrides, make command-line variables or
    # a Compose project selection into this disposable installation.
    for key in list(os.environ):
        if key.startswith(("COMPOSE_", "FRAUDWATCH_", "MLFLOW_")) or key in (
            "DATABASE_URL", "TEST_DATABASE_URL", "KAFKA_BROKERS", "MAKEFLAGS",
            "MFLAGS", "MAKEOVERRIDES", "PYTHONPATH", "GIT_DIR", "GIT_WORK_TREE",
        ):
            del os.environ[key]
    os.environ.update(COMPOSE_PROJECT_NAME=project, FRAUDWATCH_BUILD_NETWORK="default",
                      PYTHON3=sys.executable, PIP_DISABLE_PIP_VERSION_CHECK="1", PIP_QUIET="1")
    if args.action == "down":
        if (CHECKOUT / "infra/compose.yaml").is_file():
            run("docker", "compose", "-p", project, "-f", "infra/compose.yaml",
                "-f", "infra/compose.app.yaml", "-f", "infra/compose.observability.yaml",
                "down", "--volumes")
        shutil.rmtree(STATE)
        return
    if not CHECKOUT.exists():
        subprocess.run(["git", "clone", "--quiet", "--no-hardlinks", str(ROOT), str(CHECKOUT)],
                       check=True)
    if args.action == "up":
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT)
        if subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=CHECKOUT) != revision:
            raise SystemExit("Demo checkout is from a different revision. Run make demo-down first.")
        if not (STATE / "installed").exists():
            print("Installing locked dependencies in the demo checkout…", flush=True)
            run("make", "install")
            (STATE / "installed").touch()
        if not (CHECKOUT / "artifacts/candidate-model").exists():
            run(".venv/bin/python", "scripts/build_ci_model_fixture.py",
                "--output", "artifacts/candidate-model")
        if not (STATE / "running").exists():
            run("make", "migrate", "topics", "app-up", timeout=900)
        else:
            run("make", "app-up", timeout=900)
    wait_ready("app-check")
    run(".venv/bin/python", CHECKOUT / "scripts/demo_check.py")
    (STATE / "running").touch()
    if args.action in ("benchmark", "quick"):
        output = ROOT / "artifacts" / f"demo-{args.action}.json"
        extra = ["--quick"] if args.action == "quick" else []
        run(".venv/bin/python", CHECKOUT / "scripts/demo_benchmark.py", "--output", output, *extra,
            timeout=1500)
    if args.action == "lag":
        run(".venv/bin/python", CHECKOUT / "scripts/demo_lag.py")
    if args.action == "redelivery":
        run(".venv/bin/python", CHECKOUT / "scripts/demo_redelivery.py")
    if args.action == "recovery":
        run(".venv/bin/python", CHECKOUT / "scripts/demo_recovery.py")
    if args.action == "obs":
        if not (STATE / "monitoring").exists():
            check_ports(OBS_PORTS)
            (STATE / "monitoring").touch()
        run("make", "obs-up")
        wait_ready("obs-check")
        run("make", "alerts-status")
    print(f"Demo verified in {time.monotonic() - started:.1f}s. Clean up with make demo-down.")


if __name__ == "__main__":
    try:
        main()
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        sys.exit(f"Demo command failed: {error}. Clean up with make demo-down.")
