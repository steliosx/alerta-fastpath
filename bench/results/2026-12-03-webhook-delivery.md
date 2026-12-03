# How soon does a webhook actually arrive?

A Zabbix or generic sender can receive HTTP 201 while a downstream desk or automation still has no alert. On PostgreSQL 16.16, a four-worker transactional outbox let the sender finish in about 5 ms p95 and delivered every event through a short outage. Under normal conditions the downstream effect arrived in about 79 ms p95, compared with 59–60 ms for the inline webhook. A separate test exposed an ordering hazard that recipient-side deduplication alone cannot fix.

## 32 offers per second to a 55 ms HTTPS recipient

Each arm accepted 160 authenticated HTTP requests split evenly between the real Zabbix and generic handlers. A separate TLS receiver persisted effects in SQLite under the tenant and receipt identity. The fixed arrival schedule ran twice in opposite mode order. Latencies start when the sender was due to offer the request. The observed independent variables were worker count, delivery policy and a 1.5-second downstream refusal. In the fault arm the destination also committed one effect and dropped its response.

| Conditions | Delivery | Sender p95, ms | External effect p95, ms | Missing of 160 per run | Peak pending, sampled |
| --- | --- | ---: | ---: | ---: | ---: |
| Healthy | Inline | 61.8–62.1 | 59.4–59.6 | 0 | — |
| Healthy | Outbox, one worker | 5.0–5.3 | 4,156–4,178 | 0 | 78 |
| Healthy | Outbox, four workers | 5.0–5.1 | 79.3–79.5 | 0 | 5 |
| Outage and a lost response | Inline | 65.9–66.0 | 63.0–63.2 for delivered effects | **47** | — |
| Outage and a lost response | Outbox, one worker | 5.0–5.6 | 5,908–5,936 | 0 | 105 |
| Outage and a lost response | Outbox, four workers | 5.0–5.1 | 2,261–2,284 | 0 | 50–51 |

At a minimum of 55 ms per serial delivery, one worker cannot sustain 32 offers/s. Four kept up on the healthy arm. Across 12 fresh databases the test reconciled every returned receipt with the committed alert, checked problem, duplicate and recovery semantics, and tested a foreign customer. The lost response caused a second external call for the same effect under both durable modes. The receiver's durable unique key prevented a second effect. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47045634408) · [Raw timings and queue samples](2026-12-03-delivery-concurrent.json.gz)

## Recovery can arrive before the original problem

We temporarily refused just the original problem event, sent its duplicate and recovery, and submitted an urgent alert on a different parent. All four combinations of worker count and delivery policy ran in two orders. Every event eventually reached the recipient exactly once in this fixture. For consumers displaying the last arrival as current state, the delivery sequence determined the incident status.

| Claim policy | Order seen for one parent | Last state at receiver | Unrelated urgent effect |
| --- | --- | --- | --- |
| Claim any due job | Duplicate, recovery, original | Open, despite the source being closed | Arrived before delayed original |
| Hold younger undelivered events for the same tenant and parent | Original, duplicate, recovery | Closed, matching the source | 64–69 ms, before the delayed original |

Per-parent ordering left unrelated work free to drain. A permanently refused parent can stall every younger event for that parent. Operators need a bound on retry age, queue-depth and oldest-age alerts, and a policy for skipping or reconciling a poison event. If a destination needs only current state, it can reconcile securely with the writer. Consumers that require every transition need ordered delivery or a version-aware protocol. [Hosted ordering run](https://github.com/steliosx/alerta-fastpath/actions/runs/47046620007) · [All eight arms](2026-12-03-delivery-order.json.gz)

## Reproduce on a disposable runner

The tested application tree is `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`. The benchmark provisioned loopback PostgreSQL, four application threads, two scoped API keys, a private TLS CA and a separate receiver. Its PostgreSQL trigger models enqueue in the same transaction for one configured tenant. A persistent sender receipt and idempotent destination are separate requirements. The experiment covers ordinary database-generated receive IDs. Custom hook suppression, repeated caller-supplied IDs, multiple destinations, retention, a prolonged outage and loss of unreplicated WAL across sites remain open. The trigger, local destination and credentials are test fixtures.

1. Check out the exact [load driver](https://github.com/steliosx/alerta-fastpath/tree/49099312aea3b96f38e7a1b3ba0e735b5aefeac1) or the [ordering driver](https://github.com/steliosx/alerta-fastpath/tree/fb40c78d8b93adb80d19e20eb025c1ebf5ff4648). Use their manual workflow and pinned dependency install.
2. With that environment active, set `FASTPATH_PG_BINDIR` to the disposable PostgreSQL binary directory. Run `python bench/concurrent_delivery.py --disposable-local --events 160 --rate 32 --passes 2` or `python bench/ordered_delivery.py --disposable-local`.
3. Count offered, accepted, applied and missing events separately. Compare foreground and downstream tails, peak backlog, retries and final per-alert order. Choose a worker budget from the destination's real concurrency limit and sustainable ledger write rate.
