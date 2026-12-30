"""Inventory and check the six locally built images without mounting docker.sock."""

import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from image_identity import image_identity

ROOT = Path(__file__).resolve().parents[1]
TRIVY = "aquasec/trivy:0.72.0@sha256:cffe3f5161a47a6823fbd23d985795b3ed72a4c806da4c4df16266c02accdd6f"
SYFT = "anchore/syft:v1.50.0@sha256:1288ea4c8b38767b4e620c1e312c8cb26b6e887a99b4f07ab6cd19fc6f225026"


def docker(*args, **kwargs):
    subprocess.run(["docker", *args], check=True, **kwargs)


def audit():
    identity = image_identity()
    regular = identity["FRAUDWATCH_APP_TAG"]
    bundled = identity["FRAUDWATCH_SCORING_TAG"]
    images = {
        role: f"fraudwatch/{role}:{bundled if role in ('scoring', 'model-monitor') else regular}"
        for role in ("ingestion", "labels", "monitor", "operations", "scoring", "model-monitor")
    }
    docker("image", "inspect", *images.values(), stdout=subprocess.DEVNULL)
    base = Path(os.environ.get("IMAGE_AUDIT_DIR", ROOT / "artifacts/image-audit")).resolve()
    cache = base / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    reports = base / "reports" / bundled
    reports.mkdir(parents=True, exist_ok=True)
    user = ["--user", f"{os.getuid()}:{os.getgid()}"]
    cache_args = ["-v", f"{cache}:/cache", TRIVY, "image", "--cache-dir", "/cache"]
    docker("run", "--rm", *user, *cache_args, "--download-db-only", "--no-progress")
    failures = []
    for role, image in images.items():
        print(f"Auditing {image}", flush=True)
        with TemporaryDirectory(dir=base) as tmp:
            archive = Path(tmp) / "image.tar"
            with archive.open("wb") as output:
                docker("save", image, stdout=output)
            scratch = Path(tmp) / "scratch"
            scratch.mkdir()
            sandbox = ["run", "--rm", "--network", "none", "--cap-drop", "ALL", *user,
                       "-v", f"{scratch}:/tmp", "-e", "HOME=/tmp",
                       "-v", f"{archive}:/image.tar:ro"]
            with (reports / f"{role}.spdx.json").open("wb") as output:
                docker(*sandbox, "-e", "SYFT_CHECK_FOR_APP_UPDATE=false", SYFT, "scan",
                       "docker-archive:/image.tar", "-o", "spdx-json", stdout=output)
            report = reports / f"{role}.trivy.json"
            with report.open("wb") as output:
                docker(*sandbox, *cache_args, "--skip-db-update", "--skip-java-db-update",
                       "--offline-scan", "--scanners", "vuln", "--input", "/image.tar",
                       "--no-progress", "--format", "json", stdout=output)
            findings = [
                finding for target in json.loads(report.read_text()).get("Results", [])
                for finding in target.get("Vulnerabilities", [])
            ]
            critical = sum(v["Severity"] == "CRITICAL" and bool(v.get("FixedVersion"))
                           for v in findings)
            print(f"{role}: {len(findings)} findings, {critical} fixable critical")
            if critical:
                failures.append(role)
    print(f"Local inventory and advisory reports in {reports}")
    if failures:
        raise SystemExit("Fixable critical findings in " + ", ".join(failures))


if __name__ == "__main__":
    audit()
