# A three-hour shift with two planned site switches

This is a finite operator and sender trial for the integrated application at `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`. One standard hosted Ubuntu runner runs two real PostgreSQL/Patroni members with asynchronous streaming, three voting etcd members and HAProxy desks at both sites. The third site hosts only an etcd voter. Private TCP relays add a measured 50 ms round trip across sites. This lab models separate sites on one machine. It cannot measure provider independence, competing WAN traffic or durability during an unplanned partition.

Each site has two Gunicorn processes. HAProxy routes operator requests to the writer site's first worker and generic inbound traffic to its second. Each process gets one native PostgreSQL slot. The PostgreSQL application role has a four-connection limit on each physical member. The journal samples both databases' open connection counts, independently checks the asynchronous replica, and calls the actual `/management/gtg` readiness route on all four workers.

Two desks request a ten-alert queue and ten history entries under different tenant scopes and ACK distinct synthetic west alerts. A separate sender submits generic events for both tenants through both ingresses. Every fourth logical receipt is deliberately delivered twice. A warmup checks the sender ingress, both desks must deny another tenant's alert, and an untouched east alert provides a persistence control.

The long shift lasts 10,800 monotonic seconds. Each desk starts one cycle every 30 seconds, the sender schedules two distinct receipts every 45 seconds, and health observations start every 30 seconds. A blocked request skips elapsed schedule slots. The experiment requests real Patroni A→B and B→A switchovers at one and two hours while both desks and the sender keep running. Additional short, uniquely identified ACK probes bound the time to a confirmed action on the new writer. Their interval includes routing detection, request service and application-level readback. It should not be interpreted as exact packet-level downtime.

Synthetic API keys expire after the test. The driver waits for an explicit replay position on the standby before querying the final contents of both databases. The independent audit reads the public journal, checks the complete observed database rows on both members and verifies per-alert effects, provider copies, tenant identity and every returned receipt. Successful actions, ambiguous results, confirmed-but-later-unreadable actions and failed requests can be distinguished. Per-epoch p95 is emitted only when at least twenty successful requests were observed in the corresponding operation and ingress.

Use the rehearsal first. It runs 150 real seconds with the same two switch directions and a higher sampling frequency. Both modes require a manual workflow dispatch. Partial runs retain flushed JSONL evidence and carry their own completion status.

```sh
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/three-hour-ha-shift -f ha_shift=rehearsal
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/three-hour-ha-shift -f ha_shift=three-hour
python bench/audit_ha_shift_long.py ha-shift.json ha-shift.jsonl.gz
```

## Rehearsal

The exact long-run fixture completed 150.000653 monotonic seconds on PostgreSQL 16.16. Its two planned promotions moved WAL timelines from 1 to 2 to 3. Both members contained all 158 accepted operator acknowledgements and 122 accepted provider copies, including 25 duplicates. The final independent row audit found zero discrepancies. Across the two transitions, a new-writer ACK plus readback was observed at each desk 2.18–2.85 seconds after the switch request. The highest sampled total across the two databases was four application connections. [Run](https://github.com/steliosx/alerta-fastpath/actions/runs/47045962820) · [Summary](../bench/results/2026-12-03-ha-shift-rehearsal.json) · [Raw JSONL, gzip](../bench/results/2026-12-03-ha-shift-rehearsal.jsonl.gz) · [Independent audit](../bench/results/2026-12-03-ha-shift-rehearsal.audit.json)

## Three-hour result

**The full three-hour workload passed its 14 checks. The GitHub job failed during teardown.** On PostgreSQL 16.16 the workload ran for 10,800.000576 monotonic seconds, from 06:02:07 to 09:02:07 UTC. The fixture flushed all physical database rows and a final `PASS` record. Its disposable WAN-relay thread then failed to stop within the supervisor deadline. The outer summary reported `INCOMPLETE` 17.498 seconds after the workload's final record. The original hosted fixture was `0468b3cc3785ede6da0d2de0e4229629c523a8d8`. [Original failed job](https://github.com/steliosx/alerta-fastpath/actions/runs/47046677703) · [Original wrapper summary](../bench/results/2026-12-03-three-hour-ha.json) · [Raw journal](../bench/results/2026-12-03-three-hour-ha.jsonl.gz) · [Original audit run locally on the failed summary](../bench/results/2026-12-03-three-hour-ha.audit.json)

A separate replay reconciled the 18 checkpoints with all 2,760 scheduled requests, 773 attempted desk ACKs including cutover probes, 600 sender submissions and 360 health observations. Both PostgreSQL members held all **730 accepted ACKs**, exactly once each, and **594 accepted provider copies** across 476 distinct events and 118 deliberate duplicate deliveries. The remaining 43 desk ACKs had no stored effect. Six sender submissions returned HTTP 503 and accounted for no additional stored copies. The deployed fixture recorded the separate untouched-tenant check as passing. That decoy row was absent from the exported database-row stream, so the independent replay covers the desk and sender ledgers only. [Independent workload replay](../bench/results/2026-12-03-three-hour-ha.workload.json)

### Operator latency and routing

The HTTP path calibration measured 1.37 ms within the writer site and 52.40 ms across the emulated WAN. The table gives scheduled operation p95 in milliseconds at each site's ingress. ACK includes the authenticated write and its application-level readback. Queue and history each read ten entries. The steady periods had 920, 911 and 911 scheduled operations respectively, all successful and all routed to the expected writer-site application. Per-operation sample counts, p50, statuses and both cutover windows are in the replay.

| Writer period | Desk ingress | Queue | History | ACK + readback | Generic sender |
|---|---|---:|---:|---:|---:|
| First hour, A | A | 6.99 | 9.98 | 18.07 | 8.47 |
| First hour, A | B | 57.22 | 59.32 | 123.46 | 58.98 |
| Second hour, B | A | 58.66 | 62.72 | 121.96 | 60.27 |
| Second hour, B | B | 7.20 | 6.52 | 17.98 | 8.28 |
| Third hour, A | A | 7.94 | 11.42 | 18.98 | 8.31 |
| Third hour, A | B | 57.59 | 58.24 | 121.82 | 59.89 |

Patroni promoted A→B and B→A on WAL timelines 1→2→3. The first confirmed new-writer ACK and readback after the switch request took **3.02 s at ingress A and 2.36 s at B** for A→B, then **6.39 s at A and 2.86 s at B** for B→A. During those two switch windows, 4 of 9 and 7 of 9 scheduled operations returned 503. The extra cutover probes are counted separately in the journal. The route recovery times describe the first sampled working transaction at each desk.

All 358 steady-state PostgreSQL samples showed a writer, an asynchronously streaming physical replica and all four application workers ready. The largest observed steady-state replay gap was 21,448 bytes. Across the full run, 359 of 360 observations returned connection counts for both physical databases, and their sampled total peaked at four. These low-rate, planned promotions establish successful delivery on both members for the accepted writes in this workload. Unplanned site loss and sustained traffic at higher rates require separate evidence.

To reproduce the recovery offline with the benchmark dependencies installed:

```sh
python bench/recover_ha_shift_journal.py bench/results/2026-12-03-three-hour-ha.json bench/results/2026-12-03-three-hour-ha.jsonl.gz
python -m unittest discover -s bench -p test_recover_ha_shift_journal.py
```

The uncompressed original journal is 1,617,232 bytes with SHA-256 `633be569cece5467d26e8c7b491c120fed3041d9ceca35d06ef5dc4e3810b958`. It includes the later failure record. The replay requires a completed workload record followed by the failure, both physical row sets, checkpoint coverage, matching receipts, steady role and readiness evidence, and both promotions.

### Cleanup repair and short rerun

The relay now retains the transports it opens, propagates socket-read errors to each forwarding task and aborts owned transports during shutdown. The driver writes its workload summary before destroying the fixture and tracks cleanup separately. A focused regression leaves loopback sockets idle, half-closed and unread while the relay exits.

The first repair rehearsal stopped at import with an indentation error before starting the workload. The corrected source `ea418ba4284c8ec8af348168c4525f11ed899f47` passed the socket regression, then ran both promotions, reconciled both databases and completed the same shutdown path successfully. Its 150.000494-second workload verified 159 accepted ACKs and 123 provider copies, including 25 deliberate duplicates, with zero audit mismatches and `cleanup_status=PASS`. The repair was exercised for 150 seconds. The original run is the three-hour workload measurement. [Failed import](https://github.com/steliosx/alerta-fastpath/actions/runs/47073174639) · [Successful corrected rehearsal](https://github.com/steliosx/alerta-fastpath/actions/runs/47074157212) · [Summary](../bench/results/2026-12-03-ha-cleanup-rehearsal.json) · [Raw journal](../bench/results/2026-12-03-ha-cleanup-rehearsal.jsonl.gz) · [Independent audit](../bench/results/2026-12-03-ha-cleanup-rehearsal.audit.json)
