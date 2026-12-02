# Single-site and three-site PostgreSQL deployments

In one site, place Gunicorn near PostgreSQL and test the bounded native pool directly against the writer. PgBouncer is optional. A shared PgBouncer can still help when many independent workers or other clients exceed the database's connection budget. [Connection budget and settings](run.md#choose-a-connection-budget)

For a three-site deployment, use two data sites and a third-site witness.

| Site | Application and database roles |
| --- | --- |
| A | HAProxy, two separate Alerta application VMs, one Patroni/PostgreSQL member and one etcd voter. Use native pooling or a shared PgBouncer. |
| B | The same deployment as A. Its PostgreSQL member is the asynchronous standby while A is primary. |
| C | One etcd voter. It holds coordination data and carries no alert database or application traffic. |

Direct both ingress points to healthy application workers in the current PostgreSQL primary’s site. This pays the inter-site HTTP trip once per remote request. Keep authentication, alert mutation, search and immediate readback on the primary. With native pooling, use a writer endpoint or a libpq multi-host URI for the database members. Native checkout requires a writable server. With PgBouncer, route PgBouncer to the current writer and qualify custom plugins under transaction pooling. Patroni leadership and fencing protect against two servers simultaneously admitting writes. Use the reported role and application health in ingress routing.

Terminate TLS at the trusted ingress and protect inter-site HTTP, SQL, replication and control-plane links. Keep the alert API’s shared responses out of intermediary caches. Use narrowly scoped application and replication identities. The inherited server issues schema DDL at startup, so qualify schema ownership and upgrades before promising a least-privilege runtime role.

## Promotion drill

1. Run the same plugin set and configuration on the four application VMs. Record the primary and timeline, voter placement, current replication LSNs, pool limits, and how routing will fence a former primary. Prepare a separate observer holding the acknowledged request IDs.
2. Establish the healthy baseline from both sites with fixed HTTP/SQL/WAL latency and jitter. For the first repeat, match the published emulation (50 ms HTTP/SQL round trip, 100 ms WAL, 30 ms etcd). Record p50/p95/p99, throughput, errors, WAL lag in bytes and time, and duplicate/history counts.
3. In a disposable lab isolate the current primary from its quorum, then test a controlled switchover separately. Record the last successful request, failed or ambiguous writes, promotion, first successful write and correct readback from each site. Verify that at most one primary accepts writes and that old pools reconnect. Repeat in the opposite direction.
4. Match acknowledged IDs to rows after promotion. Report the loss window (RPO), time to restored service (RTO), double-applied requests, stale auth decisions and failed hooks. Async replication can lose recent alerts **and credential revocations**. If current authorization state cannot be established on promotion, keep protected traffic closed until reconciled.
5. Repeat with only the witness unavailable and with each single data site unavailable. Record observed quorum and operator intervention. Verify that restoring the former primary cannot reintroduce a second writer.

The disposable native-pool test starts two worker processes, physically streams WAL to a standby, fences the writer and promotes in both directions. It checks outage responses, alert and duplicate persistence and revocation after confirmed replay. Run it with `FASTPATH_HA_SMOKE=1` and `FASTPATH_PG_BINDIR` set to a local PostgreSQL server's binary directory. The test uses private Unix sockets. Quorum, partition, unplanned async loss and WAN recovery still require the topology drill above. The earlier healthy-site test measured placement using emulated links. [Integration tests](../fastpath_tests/test_pool_postgres.py) · [Placement experiment](https://github.com/steliosx/alrust/blob/b298edece349eea50b3c1f2346e7654c5bde5be2/docs/performance/2026-11-22-two-site-placement.md)
