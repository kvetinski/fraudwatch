# Observability contract and runbook

FraudWatch separates process telemetry from authoritative system state.
Scoring and label workers report only work performed by their own process. The
independent monitor queries committed Kafka group offsets and read-only
PostgreSQL snapshots, so lag and backlog state remain fresh when a worker
stops, crashes, or rebalances.

## Reproduce the dashboard captures

Start the [demo](demo.md), then run these commands in order. Allow about
19 minutes after startup for the [benchmark](benchmarks.md) and lag drill.

```bash
make demo-obs
make demo-benchmark
make demo-lag
```

Wait for another two Prometheus scrapes. In Grafana select the same
five-minute interval on **Services** and **Streaming**, ending after lag
returns to zero. For just the second spike, skip the benchmark.

- [Services](images/services.png) shows the scoring scrape failing during
  the planned interruption. The rate and percentile panels use rolling
  five-minute windows. Their worker rates can stay positive across a
  brief outage. The benchmark client measures each HTTP request separately.
- [Streaming](images/streaming.png) shows per-partition lag during the
  uncapped burst and again during the 40-second pause. At the end of the
  pause a database query found 4,090 delivered events without a decision.
  The lag panel samples offset differences on a different schedule.
  The drill then verified 12,000 decisions, versions and matching digests,
  with no remaining lag.

Both captures were recorded on 30 December 2026 from 04:59:51 to
05:04:51 UTC with the synthetic model. The interruption began after the
last benchmark window completed.

## Metric semantics

- `fraudwatch_ingestion_requests_total` is recorded after a final API outcome.
  `accepted` and `duplicate` mean the PostgreSQL transaction and outbox row are
  durable, not that scoring has completed.
- `fraudwatch_ingestion_outbox_published_events_total` advances only after
  Kafka acknowledgment and the outbox delivery update commit together.
- Ingestion readiness depends on PostgreSQL, which is the API's durable
  acceptance boundary. Kafka outages keep the API ready while outbox failure,
  age, and backlog telemetry show degraded downstream publication.
- `fraudwatch_scoring_events_total` and `fraudwatch_labels_events_total`
  advance only after their durable database effect and synchronous Kafka
  offset commit. Their `total` latency includes new, duplicate, and quarantined
  records.
- `fraudwatch_scoring_fraud_score` observes each newly persisted decision once.
  It follows the durable database decision, not redelivery or commit attempts.
- `fraudwatch_kafka_consumer_group_lag` is authoritative log-end minus
  committed-next-offset. Worker assignment and last poll/ack gauges diagnose a
  replica but are not backlog truth.
- `fraudwatch_model_monitor_snapshot_present` distinguishes a genuinely fresh
  zero-age snapshot from a system that has never produced one. Snapshot sample,
  labeled, positive, and coverage gauges describe the same persisted window.
- Ages and durations are seconds; timestamp gauges are Unix time. Transaction,
  customer, and terminal IDs and monetary values are never metric labels.

The monitor connects with PostgreSQL `default_transaction_read_only=on`.
Model evaluation is a separate writer restricted by code to upserting
`model_monitor_snapshots`.

## Model monitoring

Each new training run logs quantile reference bins, validation metrics, dataset
fingerprint, schema version, and model identity. Export recalculates the
portable model SHA-256 digest and writes the baseline beside the model.

The evaluator persists score PSI, PSI for every feature, sample and positive
counts, label coverage, fraud prevalence, AP, ROC-AUC, precision@1%,
recall@1%, and relative quality degradation.

The [monitoring defaults](../fraudwatch_ml/model_monitoring.py) require
at least 1,000 samples and 20 positive delayed labels in a window before
drift or quality alerts can fire. The
[alert rules](../infra/observability/rules/fraudwatch-alerts.yml) require
each condition to persist for 15 minutes.

- **Drift warning** when the highest score or feature PSI exceeds `0.20`
  and is at most `0.30`.
- **Critical drift** when that PSI exceeds `0.30`.
- **Critical quality regression** when a monitored metric drops by more
  than `20%` relative to its validation baseline.

Tune these defaults against representative labeled windows. Check the
dashboard's labeled sample count and coverage when interpreting alerts.
The [historical evaluation](replay.md#evaluation-status) uses separate
acceptance criteria.

## Local operation

For the Compose-based development stack:

```bash
make obs-config
make obs-up
make obs-check
make alerts-check
make alerts-test
make alerts-status
```

`obs-config`, `alerts-check`, and `alerts-test` use disposable,
network-disabled validator containers and read-only configuration mounts. They
do not create or attach the FraudWatch application data volumes.

Use Grafana Explore with the `Loki` data source for structured container logs.
Useful labels are `service_name`, `container`, and `environment="local"`.
Application JSON contains timestamp, severity, service, build revision,
message, and contextual outcome/source fields. Raw payloads and monetary
values must never be logged.

For the persistent Minikube stack, observability is installed automatically by
`make k8s-local-up`:

```bash
make k8s-local-smoke
make k8s-local-grafana
```

The smoke test proves application pod discovery, kube-state-metrics ingestion,
and log delivery through Alloy into Loki. Grafana is available only through
the foreground loopback port-forward. Sign in as `admin` using
`GRAFANA_ADMIN_PASSWORD` from the ignored `infra/k8s/fraudwatch.local.env`.
Kubernetes log labels include `namespace`, `pod`, `container`,
`service_name`, and `environment="kubernetes"`.

## Triage order

1. Check **Services** and `make alerts-status` for availability failures.
2. Check **Streaming** for group/partition lag, assignments, rebalances, queue
   age, last acknowledgment, and commit failures.
3. For old outbox records, verify Kafka connectivity and outbox errors before
   restarting. Accepted rows remain durable in PostgreSQL.
4. For rising consumer lag, distinguish database/model failures from a stopped
   or rebalancing worker. A failed commit leaves the offset behind the durable
   effect; redelivery is expected and idempotent.
5. For quarantine or terminal blocks, use `scripts/quarantine.py` and terminal
   reconciliation. Never delete durable records to make a gauge disappear.
6. Treat drift as actionable only when the evidence gate is one. Review feature
   PSI, score PSI, label coverage, and quality together before retraining.

Prometheus and Loki retain seven days locally and all endpoints bind to
loopback. Alertmanager uses a local no-op receiver by design; adding a real
destination requires environment-specific credentials.

On first startup, the one-shot `loki-init` service creates Loki's storage
directories with ownership for its non-root UID. A successful exited init
container is expected in `make obs-status` and does not indicate a failure.

## Monitor readiness and model changes

The independent monitor serves `/livez`, `/readyz` and `/metrics` on port
9103. Readiness requires a successful collection of Kafka and database
state within 120 seconds. During a scoring outage the monitor continues
reporting lag and outbox state. The model metrics clear until the scoring
endpoint identifies its loaded model again.

The monitor reads `fraudwatch_scoring_model_info` from the scoring service
or local port 9101. Set `FRAUDWATCH_SCORING_METRICS_URL` to point at the
scorer when using a different host port. All replicas must serve one
model. Only snapshots matching the live reference, digest and feature
schema can drive alerts. The most recent finished window wins. Recomputing
an old window cannot make it fresh. Age includes any delay beyond the
standard seven-day label lag. After 36 hours of staleness the monitor
disables drift and quality alerts until a fresh matching snapshot arrives.

The model evaluator has its own internal health server on port 9104.
An empty delayed-label window is normal on a new installation. The scheduler
reports ready after checking it and leaves the snapshot absent. Database,
model and evaluation errors mark it unready and retry within a minute.
A stalled hourly scheduler loses readiness after its interval plus two minutes.
