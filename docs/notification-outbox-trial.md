# Notification durability experiment

Inline webhooks acknowledge the caller after attempting the receiver. If the application commits an alert and its worker stops before sending, that receiver can miss the event. A transactional outbox records a delivery obligation in the same database transaction as the alert mutation. A separate worker can then deliver it after a restart. This experiment evaluates those semantics against a local idempotent sink.

The probe creates a disposable PostgreSQL schema with synthetic receipts, delivery jobs and receiver effects. The receipt models one application mutation. Fastpath's installed outbound webhook continues to use its existing delivery path.

## Delivery contract under test

- Each tenant has its own immutable delivery IDs. Repeating the same ID and payload creates one job. Reusing it with a different payload is rejected. A distinct notification for an existing alert needs its own delivery ID.
- The sender commits a mutation and a pending job together. An injected pre-commit failure leaves neither row. In the inline control, a crash after the mutation commits leaves no pending job and zero receiver effects.
- A worker claims only its tenant's due jobs with `FOR UPDATE SKIP LOCKED`. It releases the database transaction before calling the receiver. The claim has a 15-second lease and an attempt number. A definite failure schedules a retry one second later.
- A simulated crash after the receiver commits leaves the job eligible after its lease expires. The receiver saw two calls and recorded one effect under its unique tenant/delivery-ID constraint. An obsolete attempt could not acknowledge the replacement claim. The probe advanced the fixture's database deadlines to force both retry cases.
- An external webhook must persist the idempotency key atomically with its own side effect to provide that same duplicate protection. Async database promotion can lose unreplicated transactions; this single-primary probe does not establish cross-site durability.

## Measurements

Each arm sent 64 events using four clients, a synthetic 3 ms receiver delay and a separate PostgreSQL connection for receiver commits. The queued arm intentionally admitted the entire burst before allowing drains, measuring the operator-visible cost of backlog. All 64 distinct effects arrived in each arm in each run.

| Measurement | Inline, forward / reverse | Outbox, forward / reverse |
| --- | ---: | ---: |
| Admission p95, ms | 74.10 / 55.74 | 32.37 / 22.41 |
| Admitted events/s | 62.08 / 103.15 | 188.59 / 209.84 |
| Receipt to committed receiver effect p95, ms | 74.10 / 55.74 | 1,072.14 / 860.48 |
| Delivered events/s including the drain | 62.08 / 103.15 | 45.28 / 54.85 |

Acceptance was faster for the outbox in both orders. Notifications took longer to arrive when delivery started after the burst. A deployment decision needs simultaneous admission/draining, realistic downstream latency and durable receiver support. Failure tests for deployments should also measure the maximum queue age during an outage, catch-up throughput after recovery, retry limits, and the result of a Patroni promotion while a delivery is in flight.

## Repeat the local experiment

Use a non-root account with the project's Python environment and PostgreSQL server binaries. No provider URL, token or existing database is needed.

```sh
python -m bench.outbox_trial --output outbox-forward.json
python -m bench.outbox_trial --reverse --output outbox-reverse.json
```

Use `--events`, `--clients` and `--sink-delay-ms` to vary the workload. The outputs record source SHA-256, versions, fault results, admissions and completed effects. [Forward result](../bench/results/2026-12-02-transactional-outbox-laptop.json) · [Reverse result](../bench/results/2026-12-02-transactional-outbox-reverse-laptop.json)
