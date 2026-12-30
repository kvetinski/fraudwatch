#!/usr/bin/env python3
"""Export the currently registered MLflow candidate into a portable local directory.

This avoids embedding a workstation-specific SQLite registry and file:/// artifact
locations in the scoring container. No data or database volumes are modified.
"""
from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from mlflow.tracking import MlflowClient
from mlflow.exceptions import MlflowException

from fraudwatch_ml.features import FEATURE_NAMES
from fraudwatch_ml.model_integrity import sha256_tree, verify_portable_model_digest
from fraudwatch_ml.model_serialization import (
    APPROVED_SKOPS_TRUSTED_TYPES,
    SKLEARN_SERIALIZATION_FORMAT,
)
from fraudwatch_ml.scoring import FEATURE_SCHEMA_VERSION

ROOT = Path(__file__).resolve().parents[1]


def verify_existing(output: Path, expected: dict) -> None:
    """Bind a cached export to the registry run, including after a registry reset."""
    manifest = json.loads((output / "manifest.json").read_text())
    for field, value in expected.items():
        if manifest.get(field) != value:
            raise ValueError(f"Candidate mismatch in {field}")
    verify_portable_model_digest(output, manifest)
    baseline_path = output / "monitoring-baseline.json"
    if manifest["monitoring_baseline_available"] or baseline_path.exists():
        baseline = json.loads(baseline_path.read_text())
        for key in ("model_reference", "model_digest", "feature_schema_version", "dataset_fingerprint"):
            if baseline["identity"][key] != manifest[key]:
                raise ValueError(f"Monitoring baseline mismatch in {key}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "artifacts/candidate-model")
    args = parser.parse_args()

    output = args.output.resolve()
    uri = f"sqlite:///{ROOT / 'mlflow.db'}"
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    model_name = "fraudwatch-hgb"
    client = MlflowClient()
    version = client.get_model_version_by_alias(model_name, "candidate")
    reference = f"models:/{model_name}/{version.version}"
    identity = {
        "model_name": model_name,
        "model_version": str(version.version),
        "model_reference": reference,
        "run_id": version.run_id,
        "feature_names": list(FEATURE_NAMES),
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
    }
    if not version.run_id:
        raise SystemExit("Cannot verify a candidate without an MLflow run ID")
    if output.exists():
        try:
            verify_existing(output, identity)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, AttributeError) as exc:
            raise SystemExit(
                f"Cannot reuse {output} for {reference}: {exc}. "
                "Preserve the existing bundle by moving it aside, then retry."
            ) from exc
        print(f"Verified existing export for {reference} at {output}")
        return
    model = mlflow.sklearn.load_model(reference)
    print(f"MLflow model resolved: {reference}")

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".candidate-export-", dir=output.parent) as tmp:
        staged = Path(tmp) / "bundle"
        staged.mkdir()
        mlflow.sklearn.save_model(
            model,
            path=str(staged / "model"),
            serialization_format=SKLEARN_SERIALIZATION_FORMAT,
            skops_trusted_types=list(APPROVED_SKOPS_TRUSTED_TYPES),
        )

        # Validate the reserialized model on a named-feature input.
        probe = pd.DataFrame(np.zeros((1, len(FEATURE_NAMES))), columns=list(FEATURE_NAMES))
        restored = mlflow.sklearn.load_model(str(staged / "model"))
        np.testing.assert_allclose(
            model.predict_proba(probe), restored.predict_proba(probe),
            rtol=0, atol=1e-12,
        )
        model_digest = f"sha256:{sha256_tree(staged / 'model')}"
        baseline = None
        try:
            downloaded = client.download_artifacts(
                version.run_id,
                "metadata/monitoring_baseline.json",
                str(Path(tmp) / "downloaded"),
            )
            baseline = json.loads(Path(downloaded).read_text(encoding="utf-8"))
            baseline["identity"].update({
                "model_reference": reference,
                "model_digest": model_digest,
                "feature_schema_version": FEATURE_SCHEMA_VERSION,
            })
            (staged / "monitoring-baseline.json").write_text(
                json.dumps(baseline, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        except MlflowException:
            # Older locally trained candidates predate the baseline artifact.
            # They remain exportable, but model monitoring fails visibly until
            # `make model-monitor-baseline` creates the companion baseline.
            baseline = None
        manifest = {
            **identity,
            "model_digest": model_digest,
            "dataset_fingerprint": (
                baseline["identity"]["dataset_fingerprint"] if baseline else None
            ),
            "validation_metrics": baseline.get("validation_metrics") if baseline else None,
            "monitoring_baseline_available": baseline is not None,
        }
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        staged.rename(output)

    print(f"Portable model exported: {output}")
    print("Model probability round-trip parity: OK")
    print("Do NOT commit the serialized model; load only trusted model artifacts.")


if __name__ == "__main__":
    main()
