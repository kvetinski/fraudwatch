# FraudWatch architecture

FraudWatch separates durable acceptance, asynchronous delivery, stream
processing, and operational telemetry. PostgreSQL is authoritative for
accepted transactions, outbox state, fraud decisions, terminal history,
quarantine, reconciliation, and model-monitoring snapshots. Kafka transports
work but is not the dead-letter source of truth.

## Runtime components

| Component | Responsibility | Durable boundary |
|---|---|---|
| Go ingestion | Validate HTTP transactions; write transaction and outbox rows; publish pending outbox records | PostgreSQL transaction, then Kafka acknowledgment plus outbox update |
| Scoring worker | Consume `transactions.v1`, construct point-in-time terminal features, score, quarantine invalid ordering, persist versions | PostgreSQL transaction before synchronous Kafka offset commit |
| Label worker | Consume delayed labels from `fraud-labels.v1`, activate or stage labels safely | PostgreSQL transaction before synchronous Kafka offset commit |
| Independent monitor | Read committed Kafka offsets and read-only PostgreSQL state | Metrics only; never authoritative |
| Model monitor | Evaluate delayed-label windows against the bundled reference distributions | Idempotent PostgreSQL snapshot |

The API returns `202 Accepted` after the transaction and outbox event are
durable. It does not promise that Kafka publication or scoring has completed.
Redelivery is expected because consumer offsets advance only after the database
effect commits. Transaction IDs, source hashes, decision uniqueness, and
version history make repeated delivery safe.

## Ordering and recovery

A terminal's features depend on its prior event history. An out-of-order event
is therefore quarantined and atomically blocks that terminal. Other terminals
continue. Recovery creates an immutable source snapshot, replays it through a
pinned model and schema, verifies independent feature parity and content
hashes, then atomically promotes the corrected decision projection. The old
decision versions remain auditable.

Infrastructure failures are retryable and leave the Kafka offset behind.
Deterministic contract failures are durably quarantined before acknowledgment.
Model/code failures fail closed and require investigation. PostgreSQL failure
removes ingestion readiness; Kafka failure leaves ingestion ready because the
outbox is the durable acceptance boundary, while backlog telemetry shows the
degradation.

## Deployment shape

Compose supports host-oriented development and observability. Kubernetes uses
Kustomize bases plus `local` and `ci` overlays:

1. Namespace and an ignored/generated, content-addressed Secret.
2. PostgreSQL and single-node KRaft Kafka StatefulSets with persistent claims.
3. Checksum-verified migration Job.
4. Idempotent three-partition topic Job.
5. Ingestion, scoring, labels, independent monitor, and model-monitor
   Deployments.
6. Prometheus, Alertmanager, Grafana, Loki, Alloy, and kube-state-metrics.

Prometheus discovers every application pod directly, so scaling a consumer
does not hide replicas behind a Service. kube-state-metrics supplies deployment
availability and restart state. Alloy discovers FraudWatch pods and forwards
their container logs to Loki. Grafana provisions both data sources, the shared
application dashboards, and a Kubernetes workload dashboard.

Application pods run as UID/GID 10001 with read-only root filesystems, dropped
capabilities, RuntimeDefault seccomp, bounded temporary volumes, resource
requests/limits, and no service-account token. PostgreSQL and Kafka use their
image-native non-root IDs. Ingestion uses one replica with `Recreate` because
the process still combines the HTTP API and outbox publisher; this trades a
brief API gap during rollout for preventing planned publisher overlap. A
dedicated PostgreSQL session elects exactly one publisher during any accidental
or manual overlap, and every ordered batch runs on that leadership session.
Scoring and model-monitor also use `Recreate` so two model bundles do not
process concurrently; parallel scoring replicas are safe only when they use
the same immutable image.

Kustomize gives shared application configuration a content-derived ConfigMap
name. The deploy orchestrator similarly binds an immutable content-addressed
Secret into every credential consumer and verifies that Ready pods use that
identity. Active Secret value changes require an explicit confirmation after
PostgreSQL and Grafana credentials have been rotated in persistent state.

Publisher leadership serializes committed, visible outbox rows by
`(created_at, transaction_id)`. It does not impose event-time or commit order
on API transactions that are still concurrently uncommitted; downstream
terminal-order quarantine remains the safety boundary for late event time.

Exact image tags derive from runtime source inputs. Scoring and model-monitor
tags additionally include the serialized model and complete bundle digests.
The model, monitoring baseline, and manifest are embedded read-only rather than
mounted from a workstation path.

## Reliability behavior

- Identical API retries are accepted as duplicates; reusing a transaction ID
  with a different payload returns `409 Conflict`.
- Outbox publication can be retried. Consumer-side idempotency prevents an
  already stored transaction from creating a duplicate decision.
- Deterministically invalid transaction and label records are written to the
  durable `event_quarantine` ledger before their offsets are acknowledged.
  The ledger preserves Kafka coordinates, original bytes, a SHA-256 digest,
  stable reason code, status, and operator audit history. PostgreSQL is the
  dead-letter source of truth; there is no second Kafka dead-letter topic.
- Label and transaction workers acquire the same transaction-ID lock before a
  terminal lock. This closes the cross-topic arrival race, and all terminal
  history windows are calculated in one PostgreSQL statement and snapshot.
- A late event that would invalidate a terminal's feature history is
  quarantined and creates a durable terminal-order block in the same database
  transaction. Later events for that terminal are quarantined; unrelated
  terminals continue processing.
- Terminal-order blocks are deliberately fail-closed. Valid source events and
  every decision version are retained. An operator can unblock only after a
  pinned-model replay verifies source and candidate hashes plus independent
  feature parity, then atomically promotes the new projection.
- Infrastructure failures are classified separately from model/code failures.
  Both fail closed without acknowledging the current record; supervised workers
  can restart and retry transient failures, while model/code failures require
  investigation.
- `SIGINT` and `SIGTERM` stop polling for new work. A record already being
  processed finishes its PostgreSQL-plus-Kafka-commit boundary before the
  consumer closes; a record fetched after shutdown remains unacknowledged.
- Metrics are operational signals, not an audit log. PostgreSQL remains the
  source of truth.

## Event contracts

The versioned JSON Schemas in [`contracts/`](../contracts/README.md) define the
authoritative transaction and delayed-label envelopes. A shared fixture corpus
is executed by both Go and Python tests to prevent ingress and stream validation
from drifting independently.

Transactions contain exactly `transaction_id`, `customer_id`, `terminal_id`,
`amount`, and `occurred_at`. Events reject unknown fields, missing or null
amounts, booleans, negative or nonfinite values, whitespace-only IDs, loose or
timezone-free timestamps, payloads over 64 KiB, and Kafka keys different from
`terminal_id`. Zero remains a valid amount, and accepted timestamps normalize
to UTC.
