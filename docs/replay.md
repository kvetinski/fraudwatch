# Historical replay and evaluation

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
.venv/bin/python scripts/historical_gate.py --prefix local-001
```

The helper starts new scoring and label workers on ports 9201–9203 and
9301–9303 for each run. It compares three 9,000-event workloads and
the full 183 days using the same model. Use `--samples-only` to compare
features and scores across all replicas without the full replay. The sample
report is saved to `artifacts/replays/local-001-scale-1/scaling.json`
for the example prefix. Choose a new prefix per attempt. For resuming an
individual manifest use the manual procedure below.

The [evaluation workflow](../.github/workflows/evaluation.yml) supports
manual dispatch. Set the repository variable `FRAUDWATCH_MONTHLY_REPLAY`
to `true` for monthly execution on a GitHub runner. It retains manifests and
reports for 30 days. A hosted runner can differ from a local performance
target. Check the actual report and its pass/fail summary before citing it.

## Measured replica comparison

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
replica counts for all 9,000 source IDs. The samples cover the first nine
days only. They cannot establish full-history parity, holdout accuracy
or sustained capacity. The full 183-day evaluation remains open.

## Manual procedure

The replay runner requires an explicit, reusable run ID and pins the exact
dataset files, model bytes, feature schema, and Kafka topology in
`artifacts/replays/RUN_ID/manifest.json`. Export the candidate model once if the
portable bundle is not already present, then start both consumers.

Run a bounded direct-to-Kafka scoring-capacity sample:

```bash
make benchmark-replay \
  REPLAY_RUN_ID=sample-kafka-v1 \
  REPLAY_MODE=kafka \
  REPLAY_ARGS='--days 16 --per-day 1000 --timeout 600 \
    --scoring-metrics-url http://127.0.0.1:9101/metrics'
```

For the complete HTTP-to-transactional-outbox-to-Kafka path, also start the Go
API and select HTTP mode. Events for the same terminal remain ordered while
different terminals are submitted concurrently:

```bash
make benchmark-replay \
  REPLAY_RUN_ID=sample-http-v1 \
  REPLAY_MODE=http \
  REPLAY_ARGS='--days 16 --per-day 1000 --http-concurrency 16 --timeout 600 \
    --scoring-metrics-url http://127.0.0.1:9101/metrics'
```

Rerun the identical command after an interruption. Completed daily checkpoints
are skipped; an incomplete day is published again and relies on the normal
idempotency guarantees. Changing the dataset, model, mode, sampling, or
topology under an existing run ID is rejected.

Pass one unique scoring metrics URL for every active member of the scoring
consumer group. The runner hashes the portable model artifact, verifies every
worker reports that same runtime digest, and records the identities at attempt
start, every daily checkpoint, and completion. Interrupted and failed stage
work is persisted immediately and remains part of the final throughput timing.
Replay manifest v2 intentionally rejects older manifests whose timing or
runtime-model evidence is incomplete; start those measurements again with a
new run ID.

The runner reads only one source day at a time and automatically adds seven
label-only timeline days, so every transaction receives its delayed label. A
run completes only when transaction/label counts match, every decision used the
pinned model and feature schema, the HTTP outbox is drained when applicable,
and there are no pending labels, quarantines, or blocked terminals.

For a capacity run, start exactly one scoring worker per Kafka partition in
separate terminals. Keep their metrics endpoints distinct; use the same pattern
for the label workers on ports 9301-9303:

```bash
FRAUDWATCH_MODEL_DIR=artifacts/candidate-model \
  FRAUDWATCH_SCORING_METRICS_PORT=9201 make run-scoring
FRAUDWATCH_MODEL_DIR=artifacts/candidate-model \
  FRAUDWATCH_SCORING_METRICS_PORT=9202 make run-scoring
FRAUDWATCH_MODEL_DIR=artifacts/candidate-model \
  FRAUDWATCH_SCORING_METRICS_PORT=9203 make run-scoring
```

The workers use one native math thread, prepared PostgreSQL statements, and a
bounded per-partition batch by default. Override the measured defaults with
`FRAUDWATCH_NATIVE_MATH_THREADS`,
`FRAUDWATCH_SCORING_BATCH_SIZE_PER_PARTITION`,
`FRAUDWATCH_LABEL_BATCH_SIZE_PER_PARTITION`, or
`FRAUDWATCH_DB_PREPARE_THRESHOLD`. More than three workers cannot increase
parallelism while the topics have three partitions. Do not run host and
container workers simultaneously when measuring a specific topology.

Run the complete April-through-September dataset without sampling:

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
same bounded sample from the one-, two-, and three-replica runs:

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
reads one day at a time, fails on any feature/score/model/schema mismatch, and
writes machine-readable JSON plus a Markdown summary beside the replay
manifest. The reports include dataset/model identities, topology, exact
counts, workstation and database size, throughput, lag-drain time, processing
p95, calibration, average precision, ROC-AUC, Brier score,
precision/recall at 1%, and fraud scenario recall. After writing both reports,
the command exits nonzero if any required Phase 3.12 gate failed. Generated
replay evidence is ignored by Git and must be regenerated and retained outside
the repository before a release or handoff.
