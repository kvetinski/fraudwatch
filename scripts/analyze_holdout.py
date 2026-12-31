"""Score September 2018 offline with the exported candidate and pinned Handbook data."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

import mlflow.sklearn
import numpy as np
import pandas as pd

from fraudwatch_ml.data import load_transactions
from fraudwatch_ml.features import (
    FEATURE_NAMES,
    LABEL_DELAY_DAYS,
    TERMINAL_WINDOWS_DAYS,
    build_features,
)
from fraudwatch_ml.handbook import DEFAULT_DIR, verify
from fraudwatch_ml.holdout import write_analysis
from fraudwatch_ml.model_integrity import verify_portable_model_digest
from fraudwatch_ml.scoring import FEATURE_SCHEMA_VERSION

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/holdout")
    args = parser.parse_args()
    bundle = ROOT / "artifacts/candidate-model"
    manifest = json.loads((bundle / "manifest.json").read_text())
    if manifest["feature_schema_version"] != FEATURE_SCHEMA_VERSION:
        raise ValueError("Candidate feature schema differs from the scorer")
    if manifest["feature_names"] != list(FEATURE_NAMES):
        raise ValueError("Candidate feature names or order differ from the scorer")
    digest = verify_portable_model_digest(bundle, manifest)
    model = mlflow.sklearn.load_model(str(bundle / "model"))

    verify(DEFAULT_DIR)
    start = date(2018, 9, 1)
    history = timedelta(days=LABEL_DELAY_DAYS + max(TERMINAL_WINDOWS_DAYS))
    frame = load_transactions(DEFAULT_DIR, (start - history).isoformat(), "2018-10-01")
    frame = frame.sort_values(["TX_DATETIME", "TRANSACTION_ID"], kind="stable")
    # Build features before slicing so the first holdout row has its full history.
    mask = (frame["TX_DATETIME"] >= pd.Timestamp(start)).to_numpy()
    features = pd.DataFrame(build_features(frame)[mask], columns=FEATURE_NAMES)
    holdout = frame.loc[mask]
    write_analysis(
        output_dir=args.output_dir,
        model_digest=digest,
        run_id=None,
        labels=holdout["TX_FRAUD"].to_numpy(dtype=np.int8),
        scores=model.predict_proba(features)[:, 1],
        transaction_ids=holdout["TRANSACTION_ID"].to_numpy(dtype=str),
        scenarios=holdout["TX_FRAUD_SCENARIO"].to_numpy(dtype=np.int8),
        amounts=holdout["TX_AMOUNT"].to_numpy(dtype=float),
        terminal_frauds=features["terminal_30d_fraud_count"].to_numpy(dtype=float),
    )
    print(f"Offline analysis saved to {args.output_dir}")


if __name__ == "__main__":
    main()
