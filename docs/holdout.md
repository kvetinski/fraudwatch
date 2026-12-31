# How much fraud fits in a review queue?

The highest-scoring **1%** of September transactions contained **66.00% of
fraud cases** and **81.14% of fraudulent value**. Of 2,879 alerts, 1,681
were fraudulent and 1,198 were legitimate. Another 866 frauds fell outside
the queue.

These are simulated transactions from the [183-day replay](replay.md#evaluation-status).
The model scored each transaction as it arrived. This analysis ranks the
whole month after the fact to compare review capacities.

![Precision–recall curve and cumulative fraud coverage. At 1% reviewed, precision is 58.39%, recall is 66.00% and amount coverage is 81.14%.](images/holdout.png)

Only 2,547 of 287,873 transactions were fraudulent (0.885%). At the 1%
budget, **58.39% precision** means a reviewer would encounter fraud about
66 times as often as with random selection. Across score thresholds,
average precision was **0.6263**. ROC-AUC was 0.8765 and the Brier score
was 0.00447.

## What an extra review buys

Each row takes the highest scores from the same 287,873 transactions.
Precision measures the share of alerts that are fraud. Recall measures
the share of all frauds in the queue.

| Budget | Reviews | Fraud flagged | False alerts | Fraud missed | Precision | Recall | Value covered |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0.5% | 1,440 | 1,188 | 252 | 1,359 | 82.50% | 46.64% | 38.72% |
| **1%** | **2,879** | **1,681** | **1,198** | **866** | **58.39%** | **66.00%** | **81.14%** |
| 2% | 5,758 | 1,759 | 3,999 | 788 | 30.55% | 69.06% | 84.07% |
| 3% | 8,637 | 1,786 | 6,851 | 761 | 20.68% | 70.12% | 85.09% |
| 5% | 14,394 | 1,832 | 12,562 | 715 | 12.73% | 71.93% | 86.75% |
| 10% | 28,788 | 1,920 | 26,868 | 627 | 6.67% | 75.38% | 89.70% |

- **From 0.5% to 1%**, 493 of the next 1,439 reviews were frauds (34.26%).
  The queue gained 139,933.69 in fraudulent value.
- **From 1% to 2%**, 78 of the next 2,879 reviews were frauds (2.71%).
  That added 9,670.72 in fraudulent value and 2,801 false alerts.

Value coverage divides the sum of `TX_AMOUNT` for flagged frauds by the
sum for all frauds. At 1%, the queue included **267,654.55 of 329,880.75**
simulated units, leaving **62,226.20** outside it. These are gross amounts.
Estimating savings would require review costs, intervention outcomes
and recoverable losses.

## Where the 866 misses came from

The [Handbook simulator](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html#fraud-scenarios-generation)
can apply several rules to a transaction. Each fraud appears once below,
under its final `TX_FRAUD_SCENARIO` label. All rows use the same 1% queue.

| Scenario | Frauds | Flagged | Missed | Recall | Value covered | Value missed |
|---|---:|---:|---:|---:|---:|---:|
| 1 · Amount above 220 | 144 | 144 | 0 | 100.00% | 100.00% | 0.00 |
| 2 · Compromised terminal | 1,636 | 1,106 | 530 | 67.60% | 67.65% | 27,749.70 |
| 3 · Compromised customer | 767 | 431 | 336 | 56.19% | 83.60% | 34,476.50 |

**Compromised terminals accounted for 61% of missed cases.** When the
terminal's 30-day feature window contained a known fraud, the model
flagged 1,105 of 1,218 cases (90.72%). Without one, it flagged just 1
of 418 (0.24%). Labels arrive seven days late, so the window ends seven
days before scoring. Prior fraud also appeared in 739 of the 1,198 false
alerts. A terminal's history alone cannot establish that a payment is fraud.

**Compromised customers accounted for 55% of missed value.** The simulator
multiplies some customer payments by five. The model flagged 388 of 389
cases above 220, but only 43 of 378 at or below 220. That explains why
case recall and amount coverage differ so much for this scenario. The
[feature set](../fraudwatch_ml/features.py) includes amount, time and
terminal history. It has no measure of a customer's usual spending.

**Next experiment.** Compare a customer's payment with their own recent
spending and test short-term terminal activity features that are available
before labels arrive. Measure added fraud cases, value and false alerts at
the same budget. Use earlier validation windows to choose features and a
daily queue policy, then evaluate on fresh data. These September slices
suggest hypotheses and cannot establish what caused each error.

## Method and reproduction

The [training script](../scripts/train_mlflow.py) fit a histogram gradient
boosting classifier on 1 April–24 July 2018, left seven days for labels
to arrive and validated on August. September scores came from the frozen
model. Terminal history continued to update as delayed labels became
available. The [replay report](benchmarks/hgb-full-v2.json) and
[review analysis](benchmarks/hgb-holdout.json) share the same model
digest and run ID, `v2-20261231-full`.

The precision–recall curve groups equal scores at each threshold. For
a fixed review budget, the [evaluator](../fraudwatch_ml/holdout.py) rounds
the queue size up and breaks score ties by ascending source transaction ID
as text. The 0.5%, 5% and 10% budgets split ties. The 1% point does not.
Choosing a live threshold would require a separate validation period
and a policy for changing traffic and review capacity.

### Reproduce without Kafka or PostgreSQL

From a fresh checkout with Python 3.12, Git and Make, run these commands.

```bash
make model-bootstrap app-export-model
OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=1 .venv/bin/python scripts/analyze_holdout.py
```

The [offline script](../scripts/analyze_holdout.py) verifies the pinned
dataset and exported model, loads 37 days of history before September and
writes `artifacts/holdout/holdout-analysis.json` and `artifacts/holdout/holdout.png`.
An offline run has a null `run_id`. With the original candidate, all
287,873 offline scores matched the stored predictions exactly. A fresh
export can have a different digest. The older `scripts/evaluate_holdout.py`
trains a separate model through 24 August.

### Reproduce from stored decisions

Run the [automated replay](replay.md#automated-evaluation) to generate the
same files alongside the full evaluation report. That path uses the scores
and terminal history stored by the streaming workers after checking them
against offline computations. Only aggregate results and the figure are
included here.
