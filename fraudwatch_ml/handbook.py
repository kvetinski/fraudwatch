"""Acquire the pinned Handbook dataset and verify bytes before deserialization."""

import hashlib
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

PIN = json.loads(Path(__file__).with_name("handbook.json").read_text())
DEFAULT_DIR = Path(__file__).resolve().parents[1] / "data/handbook-raw/data"


def verified_bytes(path: Path) -> bytes:
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != PIN["sha256"].get(path.name):
        raise ValueError(f"Unrecognized Handbook file or checksum mismatch: {path}")
    return data


def read_day(path: Path):
    import pandas as pd

    if path.parent.resolve() == DEFAULT_DIR.resolve():
        return pd.read_pickle(BytesIO(verified_bytes(path)))
    # A custom --dataset-dir is an explicit, caller-trusted input.
    return pd.read_pickle(path)


def verify(directory: Path) -> None:
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=directory.parent, text=True
    ).strip()
    if revision != PIN["commit"]:
        raise ValueError(
            f"Expected Handbook revision {PIN['commit']}, found {revision}. "
            "Move your existing checkout aside before running make data again."
        )
    if {p.name for p in directory.glob("*.pkl")} != set(PIN["sha256"]):
        raise ValueError("Missing or unexpected Handbook daily files")
    for name in PIN["sha256"]:
        verified_bytes(directory / name)


def prepare(repo: str, directory: Path = DEFAULT_DIR) -> None:
    checkout = directory.parent
    if checkout.exists():
        verify(directory)
    else:
        checkout.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=checkout.parent) as tmp:
            stage = Path(tmp) / "dataset"
            subprocess.run(["git", "init", "--quiet", stage], check=True)
            subprocess.run(["git", "remote", "add", "origin", repo], cwd=stage, check=True)
            subprocess.run(["git", "fetch", "--depth=1", "origin", PIN["commit"]],
                           cwd=stage, check=True)
            subprocess.run(["git", "checkout", "--detach", "FETCH_HEAD"], cwd=stage, check=True)
            verify(stage / "data")
            stage.rename(checkout)
    print(f"Verified {len(PIN['sha256'])} daily files at {PIN['commit']}")


if __name__ == "__main__":
    prepare(sys.argv[1])
