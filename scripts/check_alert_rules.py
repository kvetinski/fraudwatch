#!/usr/bin/env python3
"""Print FraudWatch alert rules evaluated by the running local Prometheus."""
import json
import sys
from collections import Counter
from pathlib import Path
from urllib.request import urlopen

import yaml

RULE_FILE = Path(__file__).resolve().parents[1] / "infra/observability/rules/fraudwatch-alerts.yml"
BASE = "http://127.0.0.1:9090"


def fetch(path):
    with urlopen(BASE + path, timeout=5) as resp:
        result = json.load(resp)
    if result.get("status") != "success":
        raise RuntimeError(f"Prometheus API failed: {path}")
    return result["data"]


def main():
    groups = fetch("/api/v1/rules?type=alert")["groups"]
    configured = yaml.safe_load(RULE_FILE.read_text(encoding="utf-8"))["groups"]
    expected = Counter(
        (group["name"], rule["alert"])
        for group in configured for rule in group["rules"] if "alert" in rule
    )
    loaded = [
        (group["name"], rule)
        for group in groups if group["name"].startswith("fraudwatch-")
        for rule in group["rules"]
    ]
    actual = Counter((group, rule["name"]) for group, rule in loaded)
    print(f"FraudWatch alert rules loaded: {len(loaded)}")
    for _, rule in loaded:
        print(f"  {rule['name']:<40} {rule.get('state', 'unknown')}")
    if not expected or actual != expected:
        raise RuntimeError(
            f"Rule mismatch. Missing {list((expected - actual).elements())}, "
            f"unexpected {list((actual - expected).elements())}"
        )
    firing = fetch("/api/v1/alerts")["alerts"]
    ours = [a for a in firing if a.get("labels", {}).get("service") == "fraudwatch"]
    print(f"\nActive FraudWatch alerts: {len(ours)}")
    for a in ours:
        print(f"  {a['labels'].get('alertname')}: {a['state']}")
    print("\nLocal Alertmanager routes alerts to a dashboard-only receiver.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, RuntimeError, yaml.YAMLError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
