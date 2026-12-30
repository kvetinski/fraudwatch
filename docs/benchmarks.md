# Measure the local transaction path

Use an otherwise idle Linux machine with a fresh [demo](demo.md). Run the
measurement by itself. Leave the scoring replica count at one and the
partition count at three. Avoid other writers, recovery drills, service
restarts and extra workers during the run.

```bash
make demo
make demo-obs
make demo-benchmark
```

Allow about 16 minutes after setup. The command writes
`artifacts/demo-benchmark.json`. For a short functional check use
`make demo-benchmark-quick`, which saves a separate `artifacts/demo-quick.json`.
Keep the demo running for Grafana or run `make demo-down` to free its ports.

## Method

The [driver](../scripts/demo_benchmark.py) sends synthetic transactions
through the real HTTP, outbox, Kafka and scoring path. Each run uses fresh
IDs, eight ordered HTTP lanes, 128 terminals and 200 customers. The model
is a logistic regression fixture. No labels are submitted.

After a 30-second warm-up at 100 requests/s, three separate windows
target 100 requests/s for five minutes each. Each window drains before
the next starts. A final 6,000-request burst has no rate cap. The short
test uses a five-second warm-up and one ten-second window before the burst.

- HTTP time runs from request start to a validated new 202 response.
  The acceptance rate covers first request to last response.
- Decision time runs from the same request start to the first PostgreSQL
  query that sees the decision. A separate client polls outstanding IDs
  every 50 ms plus query time. This includes queueing and observation delay.
  Decision throughput covers first request to last observed decision.
- Scoring time comes from per-window changes in the worker's total
  histogram, including synchronous offset commit. Percentiles interpolate
  histogram buckets. They exclude upstream waiting.
- Docker supplies about one sample per second per running demo container.
  CPU cores equal CPU seconds divided by elapsed seconds. Memory uses
  Docker usage including cache. Stack peaks sum contemporaneous readings
  grouped by nearest second, excluding incomplete buckets. The client,
  observer and other host processes are outside the container totals.
- Any HTTP failure, duplicate, incorrect model digest, mismatched count,
  lag at completion, unexpected offset movement, quarantine or terminal
  block change invalidates the run. The driver checks scoring group offsets
  directly with Kafka and counts delivered outbox rows, decisions and versions.

These synthetic workloads measure local behavior. See the separate
[replay procedure](replay.md) for the trained model, replica comparisons
and historical holdout evaluation.
