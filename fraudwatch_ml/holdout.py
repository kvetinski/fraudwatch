"""Review capacity and fraud exposure on the September Handbook holdout."""

from pathlib import Path

import numpy as np
from sklearn.metrics import precision_recall_curve

from fraudwatch_ml.benchmark_replay import atomic_write_json
from fraudwatch_ml.historical_evaluation import holdout_metrics, review_order

REVIEW_FRACTIONS = (0.005, 0.01, 0.02, 0.03, 0.05, 0.10)


def _coverage(fraud: np.ndarray, selected: np.ndarray, cents: np.ndarray) -> dict:
    """Measure both case counts and gross transaction amounts within a fraud slice."""
    flagged = fraud & selected
    cases, detected = int(fraud.sum()), int(flagged.sum())
    total, covered = int(cents[fraud].sum()), int(cents[flagged].sum())
    return {
        "fraud_count": cases,
        "frauds_detected": detected,
        "frauds_missed": cases - detected,
        "recall": detected / cases if cases else None,
        "fraud_amount": total / 100,
        "flagged_fraud_amount": covered / 100,
        "missed_fraud_amount": (total - covered) / 100,
        "amount_coverage": covered / total if total else None,
    }


def _review_metrics(
    fraud, scores, cents, scenarios, terminal_frauds, reference_count
) -> dict:
    """Inputs are already in review order. Each budget uses the same ranking."""
    rank = np.arange(len(scores))
    budgets = []
    for fraction in REVIEW_FRACTIONS:
        count = int(np.ceil(len(scores) * fraction))
        coverage = _coverage(fraud, rank < count, cents)
        precision = coverage["frauds_detected"] / count
        budgets.append(
            {
                "review_fraction": fraction,
                "alert_count": count,
                "splits_score_tie": bool(
                    count < len(scores) and scores[count - 1] == scores[count]
                ),
                "false_positives": count - coverage["frauds_detected"],
                "precision": precision,
                "lift": precision / float(fraud.mean()),
                **coverage,
            }
        )

    selected = rank < reference_count
    by_scenario = {
        str(scenario): _coverage(fraud & (scenarios == scenario), selected, cents)
        for scenario in np.unique(scenarios[fraud])
    }
    # These slices describe the simulator and never participate in ranking.
    no_prior_fraud = terminal_frauds == 0
    above_rule = cents > 22_000
    slices = {
        "scenario_2_no_prior_terminal_fraud": (scenarios == 2) & no_prior_fraud,
        "scenario_2_prior_terminal_fraud": (scenarios == 2) & ~no_prior_fraud,
        "scenario_3_amount_at_most_220": (scenarios == 3) & ~above_rule,
        "scenario_3_amount_above_220": (scenarios == 3) & above_rule,
    }
    return {
        "review_budgets": budgets,
        "scenarios_at_1pct": by_scenario,
        "slices_at_1pct": {
            name: _coverage(fraud & mask, selected, cents)
            for name, mask in slices.items()
        },
        "false_positives_with_prior_terminal_fraud_at_1pct": int(
            (selected & ~fraud & ~no_prior_fraud).sum()
        ),
    }


def write_analysis(
    *,
    output_dir: Path,
    model_digest: str,
    run_id: str | None,
    labels: np.ndarray,
    scores: np.ndarray,
    transaction_ids: np.ndarray,
    scenarios: np.ndarray,
    amounts: np.ndarray,
    terminal_frauds: np.ndarray,
) -> dict:
    """Write aggregate evidence and return the original v2 report metrics."""
    arrays = (labels, scores, transaction_ids, scenarios, amounts, terminal_frauds)
    if any(a.shape != (len(labels),) for a in arrays):
        raise ValueError("Expected aligned one-dimensional holdout arrays")
    if set(np.unique(labels)) != {0, 1} or not np.array_equal(scenarios > 0, labels):
        raise ValueError("Expected both classes and a positive scenario for each fraud")
    if not np.all(np.isfinite(scores) & (scores >= 0) & (scores <= 1)):
        raise ValueError("Expected finite probability scores")
    if not np.all(np.isfinite(terminal_frauds) & (terminal_frauds >= 0)):
        raise ValueError("Invalid terminal fraud history")
    # Handbook amounts have two decimal places. Sum in hundredths to avoid drift.
    cents = np.rint(amounts * 100)
    if not np.all(
        np.isfinite(cents) & (amounts >= 0) & (abs(amounts * 100 - cents) < 1e-6)
    ):
        raise ValueError("Expected nonnegative amounts with at most two decimal places")

    metrics = holdout_metrics(labels, scores, transaction_ids, scenarios)
    order = review_order(scores, transaction_ids)
    fraud = labels[order] == 1
    cents = cents[order].astype(np.int64)
    ranked_scores = scores[order]
    analysis = {
        "run_id": run_id,
        "model_digest": model_digest,
        **{
            key: metrics[key]
            for key in (
                "records",
                "fraud_count",
                "fraud_prevalence",
                "average_precision",
                "roc_auc",
                "brier_score",
            )
        },
        **_review_metrics(
            fraud,
            ranked_scores,
            cents,
            scenarios[order],
            terminal_frauds[order],
            metrics["alert_count"],
        ),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    _plot(output_dir / "holdout.png", fraud, ranked_scores, cents, metrics)
    atomic_write_json(output_dir / "holdout-analysis.json", analysis)
    return metrics


def _plot(path: Path, fraud, scores, cents, metrics: dict) -> None:
    from matplotlib.figure import Figure
    from matplotlib.ticker import PercentFormatter

    ink, gray, blue, orange = "#152E46", "#496078", "#0968AB", "#BC4D14"
    figure = Figure(figsize=(14, 5.6), facecolor="white")
    left, right = figure.subplots(1, 2)
    figure.subplots_adjust(left=0.075, right=0.96, bottom=0.17, top=0.81, wspace=0.25)
    for ax, title, xlabel in (
        (left, "Precision vs. recall", "Recall"),
        (right, "Fraud coverage by review budget", "Share of transactions reviewed"),
    ):
        ax.set_title(title, loc="left", pad=35, fontsize=19, weight="bold", color=ink)
        ax.set_xlabel(xlabel, labelpad=10, fontsize=14, color=ink)
        ax.set_ylim(0, 1.02)
        ax.xaxis.set_major_formatter(PercentFormatter(1, decimals=0))
        ax.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
        ax.tick_params(length=0, pad=8, colors=gray, labelsize=12)
        ax.spines[:].set_visible(False)
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#DCE4EB")

    precision, recall, _ = precision_recall_curve(fraud, scores, drop_intermediate=True)
    left.set_xlim(0, 1)
    left.set_ylabel("Precision", fontsize=14, labelpad=8, color=ink)
    left.step(recall, precision, where="post", color=blue, linewidth=2.6)
    left.text(
        0,
        1.05,
        f"Average precision   {metrics['average_precision']:.4f}",
        transform=left.transAxes,
        color=gray,
        fontsize=13,
    )
    baseline = metrics["fraud_prevalence"]
    left.axhline(baseline, color=gray, linestyle="--", linewidth=1.5)
    left.text(
        0.02,
        baseline + 0.035,
        f"Random ranking   {baseline:.2%}",
        color=gray,
        fontsize=12,
    )
    point = (metrics["recall_at_1pct"], metrics["precision_at_1pct"])
    left.scatter(*point, s=105, color=orange, edgecolor="white", zorder=3)
    left.annotate(
        f"1% reviewed\n{point[0]:.1%} recall\n{point[1]:.1%} precision",
        xy=point,
        xytext=(0.18, 0.4),
        textcoords="axes fraction",
        fontsize=13,
        color=ink,
        linespacing=1.35,
        backgroundcolor="white",
        arrowprops={"arrowstyle": "-", "color": orange, "shrinkB": 7, "lw": 1.5},
    )

    # Plot all prefixes, including those between the six reported budgets.
    end = int(np.ceil(len(scores) * max(REVIEW_FRACTIONS)))
    x = np.arange(end + 1) / len(scores)
    right.set_xlim(0, max(REVIEW_FRACTIONS))
    right.axvline(0.01, color=gray, linestyle="--", linewidth=1.5)
    right.text(0.012, 0.12, "1% reviewed", color=gray, fontsize=12)
    for values, name, color, marker in (
        (fraud, "Cases", blue, "o"),
        (cents * fraud, "Amount", orange, "s"),
    ):
        total = values.sum()
        if total:
            y = np.r_[0, np.cumsum(values[:end])] / total
            k = metrics["alert_count"]
            right.plot(
                x,
                y,
                color=color,
                linewidth=2.6,
                marker=marker,
                markevery=[k],
                markersize=10,
                markeredgecolor="white",
                label=f"{name} at 1%   {y[k]:.1%}",
            )
    right.legend(
        loc="lower left",
        bbox_to_anchor=(0, 1.01),
        borderaxespad=0,
        frameon=False,
        fontsize=13,
        ncols=2,
        labelcolor=ink,
    )
    figure.savefig(path, dpi=140)
