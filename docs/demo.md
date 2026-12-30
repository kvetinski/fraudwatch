# Run a transaction through FraudWatch

Use a Git checkout on Linux with Docker Engine, Compose v2, Python 3.12
with venv support, GNU Make, curl and Git. Allow several GB for the first
install. Free loopback ports 5434, 9092, 8080, 9101 and 9102 first.

```bash
git clone https://github.com/kvetinski/fraudwatch.git
cd fraudwatch
make demo
```

Use `make demo PYTHON3=python3.12` if the system interpreter differs. The
first run installs locked dependencies and builds local images. Downloads
depend on your connection. No historical dataset, Go installation, MLflow
registry or cluster is needed.

1. The demo clones your committed HEAD into `.fraudwatch-demo/checkout`
   with its own environment, synthetic model and random Compose project.
   Uncommitted edits and local model exports are excluded.
2. It starts PostgreSQL and Kafka, applies migrations and creates the
   topics. It builds the API and workers, then waits for health checks.
3. The API accepts an event and recognizes an identical retry. A changed
   amount with the same ID returns HTTP 409. The demo checks the delivered
   outbox row, one decision, one version and the actual model digest.
   The logistic regression fixture demonstrates delivery only. Its score
   has no fraud-risk interpretation.

One local Linux run took 112 seconds from `make demo` with a fresh checkout
and cached packages and base images. A repeat against the running stack
took 2.4 seconds. Cold network downloads can extend the first run.

```text
202 accepted  demo-87e696656f9f4ae89f97b52490742d33
202 retry     duplicate=true
409 conflict  transaction_id_reused
Outbox delivered, 1 decision, 1 version, synthetic score=1.000000
```

Run `make demo-check` to repeat the proof with a new ID. Use `make demo-obs`
to add the [monitoring stack](observability.md) and open [Grafana](http://127.0.0.1:3000)
with the development login `admin` / `fraudwatch_local_only`. This also
needs ports 9103, 9090, 9093, 3100, 12345 and 3000.

## Cleanup and troubleshooting

```bash
make demo-down
```

This deletes only the demo Compose project and volumes and the disposable
checkout, including any edits inside it. Docker build cache and images
remain available. Run cleanup before changing revisions or switching to
a regular development stack. Never store work inside `.fraudwatch-demo/`.

If startup times out, inspect the demo containers before cleanup.

```bash
docker ps -a --filter "label=com.docker.compose.project=$(cat .fraudwatch-demo/project)"
```

A port conflict means another service owns the address. Stop that service
only if it belongs to you. If a dependency download fails, retry `make demo`.

## See Kafka buffering work

Run `make demo-obs`, then `make demo-lag` by itself. In Grafana open
**FraudWatch — Streaming** with a five-minute range. The driver sends
12,000 events at a target of 100 requests/s, stops the scoring container
for 40 seconds and restarts it. During the pause the API keeps accepting
transactions. Watch consumer lag grow and drain. The driver checks all
decisions, their model digests and committed offsets. Allow a further
15–30 seconds for the monitor and Prometheus to refresh.

For [performance measurements](benchmarks.md), use a separate run with no
interruption. The load drivers share a Kafka group and detect other writers.
