# Recovering the local pipeline

## Run the five drills

Use a disposable [demo](demo.md). The drill stops one container at a time,
starts it again in a cleanup handler and checks the durable rows before
moving on. It never intentionally deletes data or resets consumer offsets.
It does leave synthetic records, including a pending malformed label.

```bash
make demo
make demo-obs       # optional, for dashboards
make demo-recovery
make demo-check
```

| Interruption | Expected during the outage | Recovery and evidence |
|---|---|---|
| Scoring stopped | POST 202 and a delivered outbox row, no decision yet | Restart scoring. Wait for readiness and one decision and version. Watch group lag drain in Streaming. |
| Kafka stopped | Readiness 200, POST 202, delivery timestamp null | Restore the broker with its volume intact. Check the publisher drains the outbox and one decision appears. |
| PostgreSQL stopped | Readiness 503 and POST 503 | Restore PostgreSQL, wait for readiness and retry the same payload with the original ID. Verify one outbox event, one decision and one version. |
| Malformed label | Invalid bytes enter quarantine | The following valid label on the same partition updates both projections. Confirm the group committed past both offsets. Leave the invalid record available for inspection. |
| Negative amount on the transaction topic | The worker quarantines the invalid record | Submit an authoritative correction through the API. Verify delivery, scoring, reconciliation and the audited resolution. |

For a lost HTTP response, retry with the same ID **and payload**. A 409
means the stored payload differs. Investigate before issuing another ID.
For a consumer crash between the database and Kafka commits, expect
redelivery. Check the business rows and committed lag before intervention.

## Inspect the demo

From the repository root, inspect the transaction ID printed for a drill.

```bash
project=$(cat .fraudwatch-demo/project)
docker ps -a --filter "label=com.docker.compose.project=$project"
curl -i http://127.0.0.1:8080/readyz
curl -fsS http://127.0.0.1:9103/metrics | grep -E '^fraudwatch_(outbox|kafka_consumer_group_lag)'
docker compose -p "$project" -f .fraudwatch-demo/checkout/infra/compose.yaml \
  exec -T postgres psql -U fraudwatch -d fraudwatch -v id='PASTE_ID_HERE' <<'SQL'
SELECT t.transaction_id, o.delivered_at, d.fraud_score, d.model_digest,
       (SELECT count(*) FROM fraud_decision_versions v
         WHERE v.transaction_id=t.transaction_id) AS versions
FROM transactions t
LEFT JOIN outbox_events o USING(transaction_id)
LEFT JOIN fraud_decisions d USING(transaction_id)
WHERE t.transaction_id=:'id';
SQL
```

The monitor endpoint requires `make demo-obs`. If a drill was interrupted,
run `make demo` on the same revision to restart the containers. Finish
with `make demo-down` when you can discard the demo data. These exercises
assume intact volumes. They do not test restoration after permanent storage
loss. See [deployment](deployment.md) for application rollback.

## Operator procedures

The commands below assume a development environment.
Use actual IDs after inspecting each case. The numerical IDs are examples.

## Quarantine operations

The operator CLI supports inspection, explicit ignore, leased transaction
resubmission, reconciliation, audited resolution, and payload retention:

```bash
.venv/bin/python scripts/quarantine.py list
.venv/bin/python scripts/quarantine.py list --status all --limit 50
.venv/bin/python scripts/quarantine.py show 1
.venv/bin/python scripts/quarantine.py show 1 --payload
.venv/bin/python scripts/quarantine.py ignore 1 \
  --reason 'unrecoverable malformed source record'
```

Only resubmit a correction reconstructed from an authoritative source. Send it
through the ingestion API and outbox, never directly to Kafka:

```bash
.venv/bin/python scripts/quarantine.py resubmit 1 \
  --file corrected.json \
  --url http://127.0.0.1:8080/v1/transactions

.venv/bin/python scripts/quarantine.py reconcile 1

.venv/bin/python scripts/quarantine.py resolve 1 \
  --note 'replacement verified and scored'
```

Submission intent and a bounded lease are recorded before the HTTP request.
After a process crash or uncertain network result, wait for the lease to expire
and run `reconcile`; it checks the Go transaction, outbox, scored-transaction,
and decision records. A retry is allowed only when reconciliation proves that
none of those durable effects exist. Resolution requires a delivered outbox
event, matching payload hashes, and complete scoring state.

Pending records always retain their original payload. Purge raw payloads for
resolved or ignored records only after the minimum 30-day retention period:

```bash
.venv/bin/python scripts/quarantine.py purge --older-than-days 30
```

The source SHA-256 digest and every audit entry remain after payload purging.
`ignored` or `resolved` quarantine state does not remove a terminal-order block;
these are separate safety controls.

For a real local lifecycle smoke test, keep the API and scoring worker running:

```bash
FRAUDWATCH_INGEST_URL=http://127.0.0.1:8080/v1/transactions \
  .venv/bin/python scripts/smoke_quarantine_lifecycle.py
```

The smoke test intentionally leaves resolved quarantine and scored transaction
records as audit artifacts.

## Terminal reconciliation

Use the dedicated workflow only for a terminal blocked by an out-of-order
transaction. First freeze the complete transaction and label source under the
concrete model version and verified byte digest currently resolved by the
scoring configuration:

```bash
.venv/bin/python scripts/terminal_reconciliation.py preview TERMINAL_ID \
  --requested-by "$USER" \
  --note 'reviewed late-event quarantine'
```

Save the printed `run_id` and `source_event_sha256`. Replay creates new,
unpromoted decision versions in event-time and transaction-ID order. It checks
the online feature builder against an independent calculation before marking
the run verified:

```bash
.venv/bin/python scripts/terminal_reconciliation.py replay RUN_ID
.venv/bin/python scripts/terminal_reconciliation.py show RUN_ID
```

Review the run and then explicitly confirm the preview hash. Promotion rechecks
the source and candidate hashes in the same transaction that updates the
current decision projection, activates valid staged labels, resolves the linked
ordering quarantines, and removes the terminal block:

```bash
.venv/bin/python scripts/terminal_reconciliation.py promote RUN_ID \
  --expected-source-sha256 SOURCE_EVENT_SHA256
```

Any source change after preview or verification fails closed. Close the stale
run with an audited reason before creating a fresh preview; this does not
resolve quarantine or unblock the terminal:

```bash
.venv/bin/python scripts/terminal_reconciliation.py abandon RUN_ID \
  --requested-by "$USER" \
  --note 'source changed; replacing snapshot'
```

Migration 014 automatically abandons any still-active reconciliation preview
that predates verified model digests and records the reason in the run audit.
Create a new preview for that terminal; the terminal remains blocked until a
new verified run is promoted.

Original decisions remain in `fraud_decision_versions`; `fraud_decisions` is
only the current projection. Never resolve ordering quarantine manually as a
substitute for this workflow.

## Crash between commits and rebalance under load

In an idle demo, run `make demo-redelivery`. This additional exercise
interrupts scoring. Allow about two minutes for group session timeouts.
Use the same demo revision throughout the drill.

1. Stop the regular scorer after the group drains. Start a disposable
   process with the same model, group and database. In this process alone,
   replace the Kafka commit call with an immediate exit after the durable
   write. Check the database from another connection while lag remains.
2. Restart the normal scorer. Require one acknowledged duplicate, one
   decision, one version and an offset advanced by exactly one.
3. Send 3,000 more transactions while a second worker joins the group.
   Require two active members sharing three partitions. Send SIGTERM to
   the second worker, require a clean exit within 60 seconds and wait for
   the original worker to regain all partitions.
4. Check all delivered rows, decision versions, model digests and committed
   offsets. Fail on any new quarantine or terminal block.

The test uses local child processes and changes no production worker code.
If interrupted, restart the original scorer with `make demo` and inspect
the group before repeating the test.
