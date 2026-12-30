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

## Observed results

On 30 December 2026 the [application and driver at 139ae88](https://github.com/kvetinski/fraudwatch/commit/139ae888b320c121b3312d232e4aeeef292579bc)
ran on Linux x86-64, Ryzen 7 5800H, 16 logical CPUs, 15.0 GiB RAM,
Docker 20.10.14 and Compose 2.3.3. The [JSON report](benchmarks/compose-139ae88.json)
includes the exact model digest, counts, time ranges and per-container
measurements for all 12 services, including observability. The development
laptop also ran builds, tests, image scans and a browser during this session.
Host contention varied. Treat these numbers as observations on that machine.

Latency columns give p95 / p99 in milliseconds. The median and range
summarize the three per-run values of each statistic independently.
The burst and the 3,000 warm-up requests are excluded from those summaries.

| Window | HTTP accepted/s | Decisions/s | HTTP | Worker | Send to visible decision |
|---|---:|---:|---:|---:|---:|
| 1 | 100.01 | 99.90 | 4.13 / 5.95 | 36.25 / 47.71 | 368.58 / 394.90 |
| 2 | 99.98 | 99.82 | 16.29 / 70.54 | 45.08 / 89.52 | 394.11 / 551.92 |
| 3 | 100.01 | 99.91 | 60.00 / 119.91 | 78.50 / 186.14 | 530.52 / 743.60 |
| **Median** | **100.01** | **99.90** | **16.29 / 70.54** | **45.08 / 89.52** | **394.11 / 551.92** |
| Range | 99.98–100.01 | 99.82–99.91 | 4.13–60.00 / 5.95–119.91 | 36.25–78.50 / 47.71–186.14 | 368.58–530.52 / 394.90–743.60 |
| Burst | 1,154.48 | 433.69 | 7.98 / 10.34 | 45.97 / 49.82 | 8,806.24 / 8,893.45 |

| Window | Mean cores | Peak cores | Peak memory incl. cache (MiB) | Complete stack samples |
|---|---:|---:|---:|---:|
| 1 | 0.685 | 3.117 | 2,011.37 | 287 |
| 2 | 0.695 | 2.711 | 2,309.82 | 286 |
| 3 | 0.698 | 3.163 | 2,399.79 | 285 |
| **Median** | **0.695** | **3.117** | **2,309.82** | **286** |
| Range | 0.685–0.698 | 2.711–3.163 | 2,011.37–2,399.79 | 285–287 |
| Burst | 1.778 | 3.473 | 2,448.36 | 12 |

All 90,000 steady and 6,000 burst requests reached a matching decision,
one version and a delivered outbox row. Every window ended with zero
scoring lag, HTTP errors, new quarantine records and new terminal blocks.
The burst took 5.20 seconds to submit and 13.83 seconds through the last
visible decision. The gap shows why HTTP response time alone can hide
queueing. This experiment does not establish sustainable throughput or
historical model quality.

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
