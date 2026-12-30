# Development and local operations

Use the [synthetic demo](demo.md) for a quick tour. Stop the demo before starting these services.

## Prerequisites

- Linux (the current monitoring overlay uses Docker host networking)
- Docker Engine with Compose v2
- Python 3.12 with `venv`
- Go 1.26 or a compatible version for the ingestion module
- GNU Make and Git
- Minikube and kubectl for the persistent local Kubernetes deployment
- Kind for reproducing the ephemeral CI deployment

The setup process clones the simulated dataset from the Fraud Detection
Handbook repository and downloads Python, Go, and container dependencies.

## Quick start

From the repository root:

```bash
make setup
make test
```

`make setup` creates `.venv`, installs the project, downloads the local dataset,
starts Kafka and PostgreSQL, applies migrations, creates both Kafka topics, and
bootstraps an MLflow candidate model, then exports and verifies its portable
runtime bundle. Repeat setup reuses a verified export from the same MLflow
run. Move older exports without a run ID or a different candidate aside
before creating a fresh one. Setup already includes the metrics client.

Python installation and container builds consume hash-verified locks under
`requirements/`. Change dependency ranges in `pyproject.toml`, run `make lock`,
review the lock-file diffs, and then run `make install`. Never hand-edit a lock.

Run the host processes in separate terminals:

```bash
make run-api
make run-scoring
make run-labels
```

Useful endpoints:

| Component | Local endpoint |
|---|---|
| Ingestion liveness | `http://127.0.0.1:8080/livez` |
| Ingestion readiness | `http://127.0.0.1:8080/readyz` |
| Ingestion metrics | `http://127.0.0.1:8080/metrics` |
| Scoring liveness/readiness | `http://127.0.0.1:9101/livez`, `/readyz` |
| Scoring metrics | `http://127.0.0.1:9101/metrics` |
| Label liveness/readiness | `http://127.0.0.1:9102/livez`, `/readyz` |
| Label metrics | `http://127.0.0.1:9102/metrics` |
| Independent monitor | `http://127.0.0.1:9103/metrics` |
| MLflow UI (`make mlflow-ui`) | `http://127.0.0.1:5001` |
| Prometheus | `http://127.0.0.1:9090` |
| Alertmanager | `http://127.0.0.1:9093` |
| Loki | `http://127.0.0.1:3100/ready` |
| Alloy | `http://127.0.0.1:12345` |
| Grafana | `http://127.0.0.1:3000` |

Run `make help` to see all supported commands. `make down` removes only the
Kafka and PostgreSQL containers without deleting their named volumes.

## Stopping and cleaning the local environment

The cleanup targets are deliberately layered so routine cleanup does not erase
datasets, models, or database state:

```bash
make stop-all   # stop every Compose service; keep containers and data
make down-all   # remove every project container/network; keep volumes and files
make clean      # remove Python caches plus build/test output
```

Processes started in a foreground terminal (`make run-api`, `make run-scoring`,
`make run-labels`, and `make mlflow-ui`) are not managed by Compose. Stop those
with Ctrl+C in their terminal.

A full reset requires an explicit confirmation:

```bash
make clean-all CONFIRM=clean-all
```

This stops and removes the complete Compose stack, deletes its named volumes,
and removes `.venv`, the downloaded dataset, exported models, MLflow state,
caches, and FraudWatch-built container images. It intentionally preserves
source files, Git metadata and `.env` files. Re-run `make setup` afterward.

## Ingestion API

Submit a transaction with all five required fields:

```bash
curl --include \
  -H 'Content-Type: application/json' \
  -d '{
    "transaction_id": "demo-0001",
    "customer_id": "customer-42",
    "terminal_id": "terminal-7",
    "amount": 19.95,
    "occurred_at": "2026-11-11T12:00:00Z"
  }' \
  http://127.0.0.1:8080/v1/transactions
```

A valid new transaction returns `202 Accepted`. Amounts must be finite and
non-negative, so zero is valid. IDs must be nonempty, timestamps must be RFC
3339, unknown fields are rejected, and request bodies are limited to 64 KiB.

Ingestion errors return JSON with `code`, `message` and `request_id`. The ID
matches the `X-Request-ID` header. Codes are `invalid_transaction` (400),
`transaction_id_reused` (409) and `acceptance_unavailable` (503).

The API only promises durable acceptance into PostgreSQL and the outbox. A
`202` response does not mean the scoring consumer has already produced a fraud
decision.

## Local application containers

The repository can run the Go API and both Python workers in containers while
reusing the Kafka and PostgreSQL volumes from `infra/compose.yaml`.

```bash
make migrate
make topics
make app-config
make app-build
make app-up
make app-check
```

Stop any host-run API or workers first so ports `8080`, `9101`, and `9102` are
free. The exported candidate model under `artifacts/candidate-model/` is a
generated, read-only deployment bundle and is intentionally excluded from Git.
Re-export it whenever the MLflow candidate changes.

The scoring worker refuses to load directly from an MLflow alias. It requires a
portable bundle, hashes its model bytes, compares them with the manifest before
Kafka is initialized, and stores that exact `sha256:` digest with every stream
and reconciliation decision. Rows created before this invariant are retained
as `legacy:unverified`; their identity is never inferred from a model reference,
and the database rejects that marker on new rows.

`make app-build` produces separate ingestion, scoring, labels, monitor, model-monitor,
and operations images. Base images are digest-pinned; Python dependencies are
installed with `--require-hashes`; scoring/model-monitor images contain the
read-only model bundle and carry its digest as image metadata. `make
app-identity` shows the exact tags. A clean worktree uses the Git revision;
local changes add a deterministic dirty-source digest, and scoring tags also
include the model and complete bundle digests. The Compose services run as
non-root with a read-only root filesystem, all Linux capabilities dropped, no
privilege escalation, a
bounded temporary filesystem, and explicit CPU, memory, and PID limits.

Worker liveness only states that the process and HTTP server are running.
Readiness additionally requires PostgreSQL, a live Kafka partition assignment,
a fresh consume-loop heartbeat, and—on scoring—the loaded model. Readiness goes
false during rebalance, stalled polling, startup, and shutdown. Compose uses
`/readyz`; use `/livez` only for process-restart decisions.

Local image builds use the host network so dependency downloads follow the
Linux host's DNS and VPN routes. Kind CI uses Docker's default build network
and requires no `network.host` entitlement. To use the same build network
locally, run `make app-build FRAUDWATCH_BUILD_NETWORK=default`. This setting
only affects Dockerfile build steps. Runtime networking stays unchanged.

Inspect or stop only the application containers with:

```bash
make app-status
make app-logs
make app-stop
```

`app-stop` preserves Kafka, PostgreSQL, monitoring services, and all named
volumes. Compose overlays must retain this order because relative paths are
resolved from the first file:

```bash
docker compose -f infra/compose.yaml -f infra/compose.app.yaml config
```

## Local Kubernetes deployment

Export a trusted candidate model first, then deploy the application,
PostgreSQL, three-partition single-node Kafka, and the observability stack into
the dedicated persistent Minikube profile named `fraudwatch`:

```bash
make app-export-model       # if setup has not exported the candidate
make k8s-local-up
make k8s-local-status
make k8s-local-smoke
```

`k8s-local-up` creates ignored mode-0600 credentials on first use, starts only
the `fraudwatch` profile, builds and loads exact source/model-tagged images,
waits for the Kubernetes API, applies PostgreSQL and Kafka, runs the checksum
migration and topic Jobs, and then rolls out applications. Every mutating
command refuses to run unless the active context is exactly `fraudwatch`.
Application ConfigMaps and Secrets have content-addressed names, so a changed
reference creates a real pod revision. Normal deploys refuse changed Secret
values because PostgreSQL and Grafana credentials must first be rotated in
their persistent stores; the confirmed preserve-data procedure is documented
in [`docs/deployment.md`](deployment.md#preserve-data-credential-rotation).
The smoke test checks liveness, readiness, and metrics, submits a unique
transaction, proves its outbox delivery and persisted fraud decision, verifies
Prometheus application and Kubernetes discovery, and finds the transaction's
structured ingestion log in Loki.

Forward the API in a foreground terminal when you want to call it manually:

```bash
make k8s-local-port-forward
# API: http://127.0.0.1:8080

make k8s-local-grafana
# Grafana: http://127.0.0.1:3000
```

Grafana's username is `admin`; on first initialization its generated password
is the `GRAFANA_ADMIN_PASSWORD` value in the ignored mode-0600 local environment
file. After a preserve-data rotation, keep that file synchronized with the
password stored by Grafana.
The Kubernetes stack provisions Prometheus, Alertmanager, Grafana, Loki,
Alloy, kube-state-metrics, the shared alert rules, and all five dashboards.

Real credentials live in `infra/k8s/fraudwatch.local.env`, which is ignored.
[`infra/k8s/fraudwatch.env.example`](../infra/k8s/fraudwatch.env.example) documents
the required keys. Do not commit the generated file. Stop the local cluster
without losing its volumes using `make k8s-local-stop`. Deleting the profile
and its data requires `make k8s-local-delete CONFIRM=fraudwatch`.

CI creates `kind-fraudwatch-ci`, builds a small synthetic model bundle,
loads the same role images, applies the `ci` Kustomize overlay, and runs the
same smoke test. The real model bundle remains ignored and is never published
by CI. See [`docs/deployment.md`](deployment.md) for deployment order,
rollout, rollback, and troubleshooting details.

## Observability and alerts

Start the local monitoring overlay after the scoring and label workers are
available:

```bash
make obs-up
make obs-check
```

Grafana provisions Prometheus and Loki data sources plus four dashboards:
**Services**, **Streaming**, **Reliability**, and **Model Quality**. Telemetry
covers ingress and outbox behavior, acknowledged worker outcomes and latency,
independent committed lag for both consumer groups, durable reliability state,
and delayed-label drift/quality metrics.

For a candidate exported before monitoring baselines were introduced, create
its reference bins from labeled decisions. Set `DATASET_FINGERPRINT` to the
matching dataset fingerprint first, then evaluate a window.

```bash
make model-monitor-baseline MODEL_MONITOR_ARGS="--dataset-fingerprint ${DATASET_FINGERPRINT}"
make model-monitor-evaluate \
  MODEL_MONITOR_ARGS='--start 2026-11-17T00:00:00Z --end 2026-11-18T00:00:00Z'
```

New training runs log reference bins, validation metrics, dataset fingerprint,
schema version, and model identity to MLflow. New portable exports include the
baseline automatically. The containerized evaluator idempotently persists the
last complete delayed-label day every hour. Drift and quality alerts stay
gated until a window contains at least 1,000 samples and 20 positive labels;
the model dashboard separately exposes labeled count and label coverage.

Validate and load the Prometheus rules with:

```bash
make alerts-check
make alerts-test
make alerts-up
make alerts-status
```

The configuration and rule checks run in disposable, network-disabled
containers with read-only bind mounts. They do not start the stack or create
its application data volumes.

The rules cover service availability, stale monitoring, lag/stalls, commit and
error ratios, ingress/scoring latency, old durable backlog state, stale model
evaluation, drift, and quality regression. Alertmanager is connected but has
no external receiver credentials; alerts remain visible locally until an
approved notification destination is configured.

Prometheus, Alertmanager, Loki, Alloy, and Grafana bind to loopback using Linux
host networking. Alloy has read-only Docker-socket access to discover and tail
Compose logs; treat that socket access as privileged. The
one-shot `loki-init` service prepares the persistent storage directory for
Loki's non-root runtime user; its successful exited status is expected. The
default Grafana login is `admin` / `fraudwatch_local_only`; set
`FRAUDWATCH_GRAFANA_PASSWORD` before the first `make obs-up` for any persistent
local environment. Do not expose these services publicly. The metric contract
and incident triage order are documented in
[`docs/observability.md`](observability.md).

## Tests

```bash
make quality       # locked Ruff checks and mypy on the core event paths
make test          # Python and Go, including database integration and Go race checks
make test-python
make test-go
```

Both test targets start the local infrastructure, apply all numbered migrations
to `fraudwatch` and `fraudwatch_test`, and pass the integration database URL.
For a fast Python-only check without database integration:

```bash
.venv/bin/python -m pytest tests -q
```

Database-dependent cases are skipped when `TEST_DATABASE_URL` is not set.

Run `make quality` after installing the project. The Python checks use
`requirements/quality.lock`. Regenerate it together with the development
and runtime locks using `make lock` after changing dependency inputs.

## Repository layout

```text
fraudwatch_ml/                  shared feature, scoring, label, and reliability code
contracts/                      versioned JSON Schemas and shared contract fixtures
services/ingestion/             Go API and transactional outbox publisher
services/scoring/               Python scoring and delayed-label consumers
services/monitor/               independent read-only Kafka/PostgreSQL exporter
infra/compose.yaml              Kafka and PostgreSQL
infra/compose.app.yaml          local application-container overlay
infra/compose.observability.yaml local metrics, alerting, dashboards, and logs
infra/migrations/               ordered PostgreSQL schema files
infra/k8s/                      Kustomize bases, local/CI overlays, and lifecycle
infra/observability/            Prometheus/Grafana/Alertmanager/Loki/Alloy config
.github/workflows/              clean-checkout test and Kind E2E gates
scripts/                        setup, training, replay, verification, and operations
tests/                          Python unit and PostgreSQL integration tests
```

Local datasets, MLflow state, exported models, virtual environments, caches,
logs, and secrets are excluded from Git.

## Current limitations

The baseline is intentionally explicit about its remaining gaps:

- Terminal-order reconciliation is intentionally operator-driven and currently
  replays one terminal at a time in memory; bulk recovery scheduling is absent.
- Python dependencies are hash-locked. Dependabot checks GitHub Actions,
  Go and Docker weekly. Regenerate Python locks manually after changes.
- SQL migrations are checksum-verified and serialized by an advisory lock, but
  rollback migrations remain operator-authored rather than automatic.
- CI validates tests and an ephemeral Kind deployment. Signing and publishing
  model images to a registry remain separate release work.
- The local Kubernetes observability services are single-replica and use
  node-local persistent volumes; they are designed for development rather
  than highly available monitoring.
- Alertmanager has no external notification destination in the checked-in
  local configuration, and distributed tracing is intentionally deferred.
- Local credentials are development defaults; the services have no TLS,
  authentication, authorization, or external secret management.

These constraints make the current system suitable for controlled local
development and evaluation, not public or production traffic.


## Image inventory and package checks

Run `make image-audit` after `make app-build` from the same revision with
the same model bundle. This requires several GB of temporary disk space.
The scanner downloads an advisory database, then processes one local image
archive at a time with networking disabled. It receives no Docker socket.
The pinned Syft and Trivy containers write an SPDX inventory and an advisory
report for each of the six application images under the ignored directory
`artifacts/image-audit/reports/`. Any fixable critical finding fails the
command after all reports are written. Review lower severity and unfixed
findings separately.

The [audit workflow](../.github/workflows/image-audit.yml) runs weekly,
on demand and on pull requests touching application or build inputs.
It uses only the synthetic fixture and retains report JSON for 14 days.
Keep local reports for real models private until reviewed.
