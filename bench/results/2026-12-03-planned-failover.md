# Operator ACKs during controlled PostgreSQL switchovers

Two independent repeats each switched A→B and B→A with native pooling and PgBouncer, for eight controlled promotions. **Every one of the 694 HTTP-accepted ACKs was stored exactly once on both database members at final reconciliation.** Two additional ACKs committed even though the client did not receive a successful response. An operator who sees a timeout needs to reconcile the alert before retrying.

| Pool order | Pool | Attempts | HTTP accepted | Immediate readback confirmed | Applied without successful reply | Unchanged without successful reply | First verified ACK by desk after cutover |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| native-first | native | 183 | 167 | 166 | 1 | 15 | 2.95–6.03 s |
| native-first | pgbouncer | 169 | 168 | 168 | 0 | 1 | 7.03–10.36 s |
| pgbouncer-first | pgbouncer | 183 | 180 | 179 | 1 | 2 | 4.21–14.46 s |
| pgbouncer-first | native | 197 | 179 | 178 | 0 | 18 | 3.50–8.18 s |

The last column spans the two desks and two cutover directions within each arm. The observer distinguished a successful PUT from a successful PUT immediately followed by the correct GET. The final independent database check required the correct tenant, actor, alert, status, text and exactly one added history entry; it also checked an untouched foreign-tenant control. Every measured writer stayed within the budget of four application connections.

This was a shared laptop running two PostgreSQL 18.6 data members under Patroni 4.1.5, three etcd 3.7.2 voters, four Gunicorn application processes and two HAProxy 3.4.7 ingresses. The third site held an etcd witness. Each intersite relay injected 50 ms RTT. PgBouncer 1.26.0 used a four-connection budget and writer-aware routing. The database-backed HTTP readiness checks used the explicit keep-alive request. The two orders ran at different times, with a separate low-rate operator shift and other short tests on the laptop.

The trials cover planned promotions. A sudden primary loss before WAL reached the standby has a different recovery point. These process-level results do not measure physical VM scheduling, independent disks or production packet loss. Inspect the individual attempts, timeline changes, per-desk latency, replay fences and backend samples to reproduce them. The gzip files contain UTF-8 JSON. [Native-first samples](2026-12-03-planned-failover-native-first.json.gz) · [PgBouncer-first samples](2026-12-03-planned-failover-pgbouncer-first.json.gz) · [Reproduction instructions](../../docs/dual-site.md)

The same two pooling configurations were also exercised with the default close probe. The comparison separates healthy local and remote writes from the recovery interval. [HAProxy readiness and authenticated desk ACKs](2026-12-03-ha-readiness.md)
