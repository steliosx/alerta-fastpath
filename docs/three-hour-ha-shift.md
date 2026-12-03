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
