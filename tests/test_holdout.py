import json
from pathlib import Path

import numpy as np
import pytest

from fraudwatch_ml.holdout import write_analysis


@pytest.fixture
def sample():
    # In a tie the fraud with text ID "10" outranks the legitimate ID "2".
    n = 201
    return {
        "model_digest": "sha256:" + "a" * 64,
        "run_id": "test-full",
        "transaction_ids": np.array(["2", "10", "1", *map(str, range(11, n + 8))]),
        "scores": np.r_[0.8, 0.8, 0.9, 0.7, 0.6, np.zeros(n - 5)],
        "labels": np.r_[0, 1, 1, 1, 1, np.zeros(n - 5, dtype=int)],
        "scenarios": np.r_[0, 2, 3, 2, 3, np.zeros(n - 5, dtype=int)],
        "amounts": np.r_[500, 0.10, 220.01, 0.20, 220, np.ones(n - 5)],
        "terminal_frauds": np.r_[4, 2, np.zeros(n - 2)],
    }


def test_review_budgets_ties_and_amounts(tmp_path, sample):
    metrics = write_analysis(output_dir=tmp_path, **sample)
    report = json.loads((tmp_path / "holdout-analysis.json").read_text())
    assert (tmp_path / "holdout.png").read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
    budgets = report["review_budgets"]
    assert [row["alert_count"] for row in budgets] == [2, 3, 5, 7, 11, 21]
    small, reference, large = budgets[:3]
    assert small["splits_score_tie"] and small["frauds_detected"] == 2
    assert not reference["splits_score_tie"]
    assert reference["precision"] == metrics["precision_at_1pct"] == 2 / 3
    assert reference["recall"] == metrics["recall_at_1pct"] == 0.5
    assert reference["false_positives"] == 1
    assert reference["frauds_missed"] == 2
    assert reference["flagged_fraud_amount"] == 220.11
    assert reference["missed_fraud_amount"] == 220.20
    assert reference["amount_coverage"] == pytest.approx(220.11 / 440.31)
    assert large["amount_coverage"] == large["recall"] == 1
    assert report["false_positives_with_prior_terminal_fraud_at_1pct"] == 1
    assert report["scenarios_at_1pct"]["2"]["fraud_amount"] == 0.30
    slices = report["slices_at_1pct"]
    assert slices["scenario_2_no_prior_terminal_fraud"]["recall"] == 0
    assert slices["scenario_2_prior_terminal_fraud"]["recall"] == 1
    assert slices["scenario_3_amount_at_most_220"]["recall"] == 0
    assert slices["scenario_3_amount_above_220"]["recall"] == 1


def test_zero_amount_and_empty_slices_have_undefined_coverage(tmp_path, sample):
    sample["amounts"][:] = 0
    write_analysis(output_dir=tmp_path, **sample)
    report = json.loads((tmp_path / "holdout-analysis.json").read_text())
    assert report["review_budgets"][0]["amount_coverage"] is None
    assert report["slices_at_1pct"]["scenario_3_amount_above_220"]["recall"] is None


@pytest.mark.parametrize(
    "field,value",
    [
        ("scores", np.nan),
        ("amounts", -1),
        ("amounts", 0.011),
        ("scenarios", 2),
        ("terminal_frauds", np.inf),
    ],
)
def test_invalid_input_does_not_publish_metrics(tmp_path, sample, field, value):
    sample[field][0] = value
    with pytest.raises(ValueError):
        write_analysis(output_dir=tmp_path, **sample)
    assert not list(tmp_path.iterdir())


def test_published_analysis_reconciles_with_original_evaluation():
    directory = Path(__file__).resolve().parents[1] / "docs/benchmarks"
    full = json.loads((directory / "hgb-full-v2.json").read_text())
    report = json.loads((directory / "hgb-holdout.json").read_text())
    metrics = full["september_holdout"]
    assert report["run_id"] == full["run_id"]
    assert report["model_digest"] == full["model"]["digest"]
    assert report["average_precision"] == metrics["average_precision"]
    for row in report["review_budgets"]:
        assert row["frauds_detected"] + row["frauds_missed"] == metrics["fraud_count"]
        assert row["frauds_detected"] + row["false_positives"] == row["alert_count"]
        assert row["flagged_fraud_amount"] + row[
            "missed_fraud_amount"
        ] == pytest.approx(row["fraud_amount"])
    reference = next(
        r for r in report["review_budgets"] if r["review_fraction"] == 0.01
    )
    assert reference["precision"] == metrics["precision_at_1pct"]
    assert reference["recall"] == metrics["recall_at_1pct"]
    scenarios = report["scenarios_at_1pct"]
    for scenario, row in scenarios.items():
        assert row["recall"] == metrics["scenario_recall"][scenario]["recall"]
    for key in ("flagged_fraud_amount", "missed_fraud_amount", "frauds_missed"):
        assert sum(row[key] for row in scenarios.values()) == pytest.approx(
            reference[key]
        )
