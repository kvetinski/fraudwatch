# FraudWatch

[![CI](https://github.com/kvetinski/fraudwatch/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/kvetinski/fraudwatch/actions/workflows/ci.yml)

FraudWatch scores payment transactions for fraud. The Go API keeps
accepting transactions when Python scoring workers stop. A PostgreSQL
outbox and Kafka buffer the work until scoring resumes.

[Run the demo](#try-it) · [Explore the architecture](#architecture) · [See what the model missed](docs/holdout.md)

## Try it

From a Git checkout on Linux with Docker Compose v2, Python 3.12 with
venv, GNU Make and curl, run the following command.

```bash
make demo
```

The [demo](docs/demo.md) installs locked dependencies in a disposable
checkout and builds a synthetic model. One local run with cached packages
and base images took 112 seconds. First downloads can take longer.

```text
202 accepted  demo-87e696656f9f4ae89f97b52490742d33
202 retry     duplicate=true
409 conflict  transaction_id_reused
Outbox delivered, 1 decision, 1 version, synthetic score=1.000000
```

`202` means the transaction and its outbox event are durable. The demo
waits for the decision separately and checks the model digest. The fixture
score illustrates the pipeline and has no fraud-risk interpretation.

```bash
make demo-check      # repeat with a fresh ID
make demo-obs        # start Grafana, Prometheus, Alertmanager, Loki and Alloy
make demo-recovery   # run five failure drills on the demo stack
make demo-redelivery # test a crash between commits and a live rebalance
make demo-down       # discard the demo checkout and its volumes
```

## Architecture

```mermaid
flowchart TD
    Client -->|POST /v1/transactions| API[Go ingestion]
    API -->|Atomic write| Outbox[(PostgreSQL transactions and outbox)]
    API -->|202 after commit| Client
    Outbox --> Publisher[Go publisher]
    Publisher -->|Key by terminal_id| Tx[Kafka transactions.v1]
    Tx --> Scorer[Python scoring]
    Model[Verified model bundle] --> Scorer
    Replay[Historical replay] -->|Key by transaction_id| Labels[Kafka fraud-labels.v1]
    Labels --> Worker[Python label consumer]
    Scorer -->|Decisions and terminal history| DB[(PostgreSQL)]
    Worker -->|Active or pending labels| DB
    Scorer -. Invalid events .-> Q[PostgreSQL quarantine]
    Worker -. Invalid events .-> Q
```

The PostgreSQL nodes represent one database. The publisher marks delivery
after Kafka acknowledges the event. Workers commit offsets after the
database write. Redelivery is expected, so transaction IDs and payload
checks protect against duplicate effects.

Delayed labels update point-in-time terminal features. Out-of-order
events block the affected terminal until a verified replay can promote
new decisions while preserving previous versions.

## Local measurements

One scoring worker, three Kafka partitions, the synthetic model and
monitoring enabled. Latencies are p95 / p99 in milliseconds.

| Workload | Accepted/s | Decisions/s | HTTP | Send to visible decision | Mean CPU cores | Peak MiB |
|---|---:|---:|---:|---:|---:|---:|
| 100/s, median of three 5-minute runs | 100.01 | 99.90 | 16 / 71 | 394 / 552 | 0.70 | 2,310 |
| 6,000-request uncapped burst | 1,154.48 | 433.69 | 8 / 10 | 8,806 / 8,893 | 1.78 | 2,448 |

The burst finished submitting in 5.2 seconds. Scoring caught up after
13.8 seconds from the first request. All 96,000 measured IDs had one
decision and one version. Run `make demo-benchmark` after `make demo-obs`.
See [individual runs and host conditions](docs/benchmarks.md) and the
[raw summaries](docs/benchmarks/compose-139ae88.json).

## Model performance

In a separate [183-day replay](docs/replay.md#evaluation-status), three
workers scored **1,754,155 simulated transactions** with a trained gradient
boosting model. Every feature and score matched the offline calculation.

The highest-scoring 1% of September transactions contained **66.00% of
frauds and 81.14% of fraudulent value**. Of 2,879 alerts, 1,681 were frauds
(58.39% precision). Doubling the queue added 78 frauds and 2,801 false alerts.

![September precision–recall curve and coverage of fraud cases and amounts by review budget](docs/images/holdout.png)

The [holdout analysis](docs/holdout.md) breaks down the 866 missed cases,
compares six review budgets and shows how to reproduce the results offline.

## What recovery looks like

These Grafana panels cover the same five minutes. After the burst,
`make demo-lag` sent 12,000 more requests and stopped scoring for 40 seconds.
The scoring health check dropped while ingestion continued.

![Services dashboard showing a scoring outage, HTTP rate and latency](docs/images/services.png)

The first lag spike came from the burst. The larger spike came from the
pause. At restart, 4,090 delivered events were waiting for decisions.
All three partitions drained and the drill verified all 12,000 decisions.

![Streaming dashboard showing both lag spikes and zero final group lag](docs/images/streaming.png)

## Explore the project

| Guide | What to look for |
|---|---|
| [Demo](docs/demo.md) | Prerequisites, ports, sample output and cleanup |
| [Architecture](docs/architecture.md) | Data ownership, ordering, delivery and model identity |
| [Contracts](contracts/README.md) | JSON Schemas and shared validation fixtures |
| [Recovery](docs/recovery.md) | Broker and database outages, quarantine and reconciliation |
| [Development](docs/development.md) | Model training, API, Compose, tests and cleanup |
| [Historical replay](docs/replay.md) | Replica scaling, feature parity and acceptance checks |
| [Model evaluation](docs/holdout.md) | Precision, recall, fraud value and errors by scenario |
| [Observability](docs/observability.md) | Metrics, dashboards, alert thresholds and logs |
| [Kubernetes](docs/deployment.md) | Persistent Minikube, ephemeral Kind CI, rollouts and rollback |

## Scope

This is a local engineering project. PostgreSQL and Kafka run as single
instances. API authentication, TLS, managed secrets, high availability
and external alert delivery are outside the demo. Keep it on a trusted
machine. CI uses synthetic data and checks delivery, metrics and logs in Kind.
The model evaluation uses the Handbook simulation. The review budgets
describe a retrospective ranking of one month of simulated payments.

## License

FraudWatch is licensed under the [MIT License](LICENSE).
