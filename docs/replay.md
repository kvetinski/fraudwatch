# Historical replay and evaluation

## Evaluation status

**The full v2 evaluation passed all six engineering checks on 31 December 2026.**
The [results and model digest](benchmarks/hgb-full-v2.json) come from
run `v2-20261231-full` at commit `a0a22eb`. The run used a trained
histogram gradient boosting model, three scoring workers and three label
workers on a Linux laptop with 16 logical CPUs and 15 GiB of RAM.

The **replay** sent all 1,754,155 transactions from April through September
2018 directly to Kafka and delivered 1,754,155 labels with a simulated
seven-day delay. It completed all 190 daily checkpoints in one attempt.
Both consumer groups finished with zero lag. No labels remained pending,
no events entered quarantine and no terminals were blocked.

The [evaluation](../scripts/evaluate_replay.py) then recomputed every
feature vector and score offline. The maximum absolute difference was
zero for both. Separate 9,000-transaction samples tested replica scaling.

| Check | Target | Observed |
|---|---|---|
| Three-worker sample throughput | At least 500 transactions/s | 781.7/s |
| Full replay time | Under 60 minutes | 45 min 33 s |
| Scoring worker p95 | Under 100 ms | 47.0 ms |
| Longest daily wait for decisions | Under 300 s | 16.6 s |
| Replica agreement | Same features and scores with 1, 2 and 3 workers | 9,000 of 9,000 matched |
| Model identity | All workers match the pinned digest | Verified at startup, all 190 checkpoints and completion |

The full replay averaged **642.0 transactions/s** including label delivery
and checkpoints. This timing excludes training, the replica samples and
offline evaluation. Worker latency through offset commit was **47.0 ms p95
and 64.6 ms p99**, estimated from the three workers' combined histogram.
The [HTTP benchmark](benchmarks.md) measures a separate path through the
API and outbox.

### September holdout

The six checks above measure system behavior. Predictive performance
comes from a separate ranking of September's 287,873 transactions.
The top 1% contained 1,681 of 2,547 frauds and 1,198 legitimate payments.
That gives **58.39% precision, 66.00% recall and 81.14% coverage of
fraudulent value**.

The [holdout analysis](holdout.md) includes the precision–recall curve,
six review budgets, errors by scenario and an offline reproduction path.
The [aggregate results](benchmarks/hgb-holdout.json) use the stored scores
from the same replay.

## Dataset

Run `make data` to fetch the [Handbook simulation](https://github.com/Fraud-Detection-Handbook/simulated-data-raw/tree/6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a).
The [manifest](../fraudwatch_ml/handbook.json) pins the revision and
SHA-256 of each of the 183 daily files. Setup verifies all days, and
default readers check the bytes again before loading each pickle.
If verification fails, preserve the existing checkout elsewhere and rerun
`make data`. Use only trusted inputs for a custom `--dataset-dir`. The
caller controls the contents of that directory.

## Automated evaluation

Use a fresh checkout and empty development database with no other workers
or writers. This path trains a numbered model and can take hours. The
[synthetic demo](demo.md) uses separate inputs and must be stopped first.

```bash
make model-bootstrap app-export-model migrate topics
export OMP_NUM_THREADS=2 OPENBLAS_NUM_THREADS=1
.venv/bin/python scripts/historical_gate.py --prefix local-001
```

The helper starts new scoring and label workers on ports 9201–9203 and
9301–9303 for each run. It compares three 9,000-transaction workloads and
the full 183 days using the same model. Open the files under
`artifacts/replays/local-001-full/` when it finishes.

| File | Contents |
|---|---|
| `phase-3.12-report.md` | Readable summary, engineering checks and model metrics |
| `phase-3.12-report.json` | Detailed evidence, runtime identities and performance |
| `holdout.png` | Precision–recall and review budget curves |
| `holdout-analysis.json` | Queue counts, amount coverage and errors by scenario |

Use `--samples-only` to compare replicas without running the full replay.
That mode saves `artifacts/replays/local-001-scale-1/scaling.json` for the
example prefix. Choose a new prefix per attempt. To resume an individual
manifest, use the [manual procedure](#manual-procedure).

The [evaluation workflow](../.github/workflows/evaluation.yml) supports
manual dispatch. Set the repository variable `FRAUDWATCH_MONTHLY_REPLAY`
to `true` for monthly execution on a GitHub runner. It retains manifests and
reports for 30 days. A hosted runner can differ from a local performance
target. Check the actual report and its pass/fail summary before citing it.

## Measured replica comparison

These earlier samples are independent of the [full evaluation](#evaluation-status).

On 30 December 2026, the [same Linux host](benchmarks.md#observed-results)
ran the bounded procedure twice, once [during Kind image imports](benchmarks/hgb-shared.json)
and again [after removing the cluster](benchmarks/hgb-repeat.json). Each
series started with empty PostgreSQL and Kafka volumes. Both used the
same trained HGB candidate and the first 1,000 transactions per day
for 1–9 April 2018. Each run also replayed the 9,000 delayed labels.
The [driver](../scripts/historical_gate.py) at `5bf6d4b` used the worker
and replay code from `77c8ff3`, unchanged between these revisions.

Each row uses the indicated replica count for both workers. Transaction
rate divides the decision count by time spent submitting to Kafka and
waiting for decisions. Overall rate includes labels and checkpoints across
the replay attempt. Both are in transactions/s. This path bypasses HTTP.

| Replicas | Transaction rate, shared | Transaction rate, repeat | Overall, shared | Overall, repeat |
|---:|---:|---:|---:|---:|
| 1 | 320.5 | 342.6 | 284.2 | 303.8 |
| 2 | 347.5 | 505.1 | 283.2 | 417.8 |
| 3 | 340.7 | 766.3 | 273.1 | 596.4 |

The three-worker transaction rate met the 500/s target on the repeat
and missed it during the shared run. With one measurement per condition
we cannot isolate the cause of the difference.

Both comparisons found identical features and scores across all three
replica counts for all 9,000 source IDs. These samples cannot establish
full-history parity, holdout accuracy or sustained capacity.

## Manual procedure

The replay runner pins the dataset files, model bytes, feature schema
and Kafka topology in `artifacts/replays/RUN_ID/manifest.json`. Start
with the same fresh stack as the automated evaluation.

```bash
make model-bootstrap app-export-model migrate topics
```

### Single-worker examples

Start `make run-scoring` and `make run-labels` in separate terminals.
Use this example to measure a bounded sample directly through Kafka.

```bash
make benchmark-replay \
  REPLAY_RUN_ID=sample-kafka-v1 \
  REPLAY_MODE=kafka \
  REPLAY_ARGS='--days 16 --per-day 1000 --timeout 600 \
    --scoring-metrics-url http://127.0.0.1:9101/metrics'
```

To include HTTP ingestion and the outbox, also start `make run-api`
and select HTTP mode. Events for each terminal remain ordered while
different terminals are submitted concurrently.

```bash
make benchmark-replay \
  REPLAY_RUN_ID=sample-http-v1 \
  REPLAY_MODE=http \
  REPLAY_ARGS='--days 16 --per-day 1000 --http-concurrency 16 --timeout 600 \
    --scoring-metrics-url http://127.0.0.1:9101/metrics'
```

Rerun the identical command after an interruption. Completed daily checkpoints
are skipped. An incomplete day is published again and relies on the normal
idempotency guarantees. Changing the dataset, model, mode, sampling, or
topology under an existing run ID is rejected.

Pass one unique scoring metrics URL for every active member of the scoring
consumer group. The runner hashes the portable model artifact, verifies every
worker reports that same runtime digest, and records the identities at attempt
start, every daily checkpoint, and completion. Interrupted and failed stage
work is persisted immediately and remains part of the final throughput timing.
Replay manifest v2 intentionally rejects older manifests whose timing or
runtime-model evidence is incomplete. Start those measurements again with a
new run ID.

The runner reads only one source day at a time and automatically adds seven
label-only timeline days, so every transaction receives its delayed label. A
run completes only when transaction/label counts match, every decision used the
pinned model and feature schema, the HTTP outbox is drained when applicable,
and there are no pending labels, quarantines, or blocked terminals.

### Full replay with manual workers

Start with no workers running and a fresh database. Generate the three
scaling manifests used below. Keep the same model, database and topics
for the full run.

```bash
.venv/bin/python scripts/historical_gate.py --prefix phase312 --samples-only
```

Start one scoring worker and one label worker per partition. Run each
command in a separate terminal and wait for all six workers to be ready.

```bash
FRAUDWATCH_SCORING_METRICS_PORT=9201 make run-scoring
FRAUDWATCH_SCORING_METRICS_PORT=9202 make run-scoring
FRAUDWATCH_SCORING_METRICS_PORT=9203 make run-scoring
FRAUDWATCH_LABEL_METRICS_PORT=9301 make run-labels
FRAUDWATCH_LABEL_METRICS_PORT=9302 make run-labels
FRAUDWATCH_LABEL_METRICS_PORT=9303 make run-labels
```

The workers use one native math thread, prepared PostgreSQL statements, and a
bounded per-partition batch by default. Override the measured defaults with
`FRAUDWATCH_NATIVE_MATH_THREADS`,
`FRAUDWATCH_SCORING_BATCH_SIZE_PER_PARTITION`,
`FRAUDWATCH_LABEL_BATCH_SIZE_PER_PARTITION`, or
`FRAUDWATCH_DB_PREPARE_THRESHOLD`. More than three workers cannot increase
parallelism while the topics have three partitions. Do not run host and
container workers simultaneously when measuring a specific topology.

Run the complete April-through-September dataset without sampling.

```bash
make benchmark-replay \
  REPLAY_RUN_ID=phase312-full-v2 \
  REPLAY_MODE=kafka \
  REPLAY_ARGS='--days 183 --per-day 0 --timeout 900 \
    --scoring-metrics-url http://127.0.0.1:9201/metrics \
    --scoring-metrics-url http://127.0.0.1:9202/metrics \
    --scoring-metrics-url http://127.0.0.1:9203/metrics'
```

Keep the scoring workers alive after the replay so their latency histograms can
be collected. Then verify every stored feature vector and score against the
offline implementation, compute September holdout metrics, and compare the
same bounded sample from the one-, two-, and three-replica runs.

```bash
make evaluate-replay \
  EVALUATION_RUN_ID=phase312-full-v2 \
  EVALUATION_ARGS='\
    --scaling-manifest artifacts/replays/phase312-scale-1/manifest.json \
    --scaling-manifest artifacts/replays/phase312-scale-2/manifest.json \
    --scaling-manifest artifacts/replays/phase312-scale-3/manifest.json \
    --metrics-url http://127.0.0.1:9201/metrics \
    --metrics-url http://127.0.0.1:9202/metrics \
    --metrics-url http://127.0.0.1:9203/metrics'
```

The evaluator requires a completed, unsampled 183-day manifest plus exactly
one compatible scaling manifest for each of 1, 2, and 3 scoring replicas. It
reads one day at a time and checks model identity, feature schema and
numeric tolerances. It writes the [four evaluation files](#automated-evaluation)
beside the manifest and exits nonzero if any engineering check fails.

Git ignores `artifacts/replays/`. Retain the manifests and reports with
the model bundle for verification. The [published summary](benchmarks/hgb-full-v2.json)
includes the original report and manifest checksums, worker histogram
buckets and an independent check of committed Kafka offsets. Those offset
totals include the three scaling samples and the full replay.
