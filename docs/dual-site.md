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
5. Repeat with only the witness unavailable and with each single data site unavailable. Record observed quorum and operator intervention. Verify that restoring the former primary cannot reintroduce a second writer. The [witness and majority experiment](witness-quorum.md) measures the voter-only cases with direct PostgreSQL commits and both scoped desks.

The disposable native-pool test starts two worker processes, physically streams WAL to a standby, fences the writer and promotes in both directions. It checks outage responses, alert and duplicate persistence and revocation after confirmed replay. Run it with `FASTPATH_HA_SMOKE=1` and `FASTPATH_PG_BINDIR` set to a local PostgreSQL server's binary directory. The test uses private Unix sockets. Quorum, partition, unplanned async loss and WAN recovery still require the topology drill above. The earlier healthy-site test measured placement using emulated links. [Integration tests](../fastpath_tests/test_pool_postgres.py) · [Placement experiment](https://github.com/steliosx/alrust/blob/b298edece349eea50b3c1f2346e7654c5bde5be2/docs/performance/2026-11-22-two-site-placement.md)

## Place the application near the primary

A laptop trial measured what a remote operator sees when the application and database sit on opposite ends of the same emulated link. Each cell gives the median for three fresh Chromium desks in milliseconds. The unchanged local path took 129 ms to open the first ten alerts and 207 ms to confirm an acknowledgement. Small differences at 10 ms include laptop and browser timing noise.

| Injected round trip | HTTP crosses sites, first ten | HTTP crosses sites, confirmed ACK | SQL crosses sites, first ten | SQL crosses sites, confirmed ACK |
| ---: | ---: | ---: | ---: | ---: |
| 10 ms | 118 | 145 | 251 | 522 |
| 50 ms | 128 | 234 | 840 | 1,920 |
| 100 ms | 223 | 254 | 844 | 3,589 |

The acknowledgement includes normal authorization, hooks and an immediate detail read. Placing the application beside the writer made both desk operations faster at each tested RTT. All 21 acknowledged updates were independently counted on PostgreSQL 18.6. The single-writer lab used a native pool of four and 1,000 synthetic alerts. It did not exercise failover, TLS, packet loss or the etcd witness. Repeat with local customizations before choosing the ingress routing policy. [Raw measurements and source revision](../bench/results/2026-12-02-operator-placement-laptop.json) · [Local replication instructions](operator-console.md#compare-placement-across-two-data-sites)

## Compare the two pool designs through a controlled switchover

Run the integrated trial on a disposable Linux host as a non-root user. Install the Fastpath environment with Gunicorn, PostgreSQL server tools, Patroni with its etcd3 driver, etcd with the v3 HTTP gateway, HAProxy and PgBouncer. Put the daemons on PATH or pass their absolute paths using the flags shown by the runner. The host needs enough memory for three etcd voters, two PostgreSQL servers, two Patroni processes, two HAProxy processes and four Gunicorn workers. The PgBouncer arm starts two additional processes.

If the default temporary directory has a per-user memory or space quota, set `TMPDIR` to a short disk-backed directory writable by the lab user. Each etcd member preallocates its own WAL. Keep optional daemon logs under a private directory.

From the checkout, run both orders to expose host warm-up effects. Each invocation creates two fresh clusters and performs four switchovers. Start with `--samples 3` for a functional smoke. Record the commit and use a clean checkout for measurements.

```sh
python bench/ha_capacity.py --disposable-local --pg-bin "$(pg_config --bindir)" \
  --rtt-ms 50 --samples 24 --order native-first > ha-native-first.json
python bench/ha_capacity.py --disposable-local --pg-bin "$(pg_config --bindir)" \
  --rtt-ms 50 --samples 24 --order pgbouncer-first > ha-pgbouncer-first.json
```

Each data site runs two separate one-worker Gunicorn processes. An HAProxy instance at each site checks both Patroni roles, routes HTTP to applications in the writer’s site and directs SQL to the writable member. An ambiguous role check closes HTTP ingress. The native arm permits one database connection per application process. The transaction-pooling arm disables native pooling and permits two server connections per site through PgBouncer. The application PostgreSQL role has a four-connection limit in both arms. Observer connections use a separate identity.

The third site runs an etcd voter only. Private TCP relays inject half the selected round trip in each direction on remote HTTP, SQL, role-health, WAL and etcd peer paths. Each Patroni instance uses its local etcd voter. The runner measures a direct and a delayed request to the same Patroni endpoint before accepting the calibration. All processes share one host and each virtual site uses loopback. The trial measures controlled A→B and B→A promotion with async streaming. Separate drills cover network partitions, sudden primary loss, real VMs, TLS, bandwidth, jitter and production sizing.

Two concurrent desks use customer-scoped keys. The default HTTP deadline is ten seconds per PUT or GET. Each HAProxy checks application readiness every two seconds and writer roles every 500 ms. Adjust `--desk-timeout` to your client’s deadline and `--app-check-ms` to your ingress interval. The output retains both values. Each healthy phase also records a database-free HTTP handler through the direct worker, local ingress and remote ingress to separate forwarding cost from the authenticated desk action. Each request uses a fresh alert ID. Confirmed latency includes the authenticated ACK and the subsequent GET of the same alert and customer. `steady` reports both desks with A active, B active and A active again. Each entry in `switchovers` reports elapsed time from switchover submission to the first ACK and readback served by the new writer’s site. The sample retains both response routes, including crossovers. The runner suppresses p95 below 20 confirmed samples and p99 below 100. Repeated cold clusters provide the independent failover observations needed for comparison.

Use `observed_writer` for the maximum observed application backend count and sampled replay gap by writer. PostgreSQL's `replay_lag` can be null during idle periods. Inspect the sample count alongside the maximum. For each cutover and at the end, the observer waits for a recorded LSN on the current standby, then independently reads every attempted ID on both members. It checks the customer, status, exact actor, unique ACK history text and total history length. `uncertain_applied_ids` records operations that committed despite an inconclusive client result. The trial retains those IDs without retrying them. Any lost accepted ACK, inconsistent history, role-routing failure in steady state, or recovery mismatch fails the result. A zero count of lost ACKs applies to the observed controlled switchovers. [Trial runner](../bench/ha_capacity.py)

### Keep the HTTP readiness check and avoid Gunicorn close delays

A focused test replayed ordinary GETs through two HAProxy 3.4.7 ingress processes to synthetic Gunicorn 27.0.1 gthread workers. Both configurations required an HTTP 200 from the readiness handler. The first used the default HTTP/1.0 health request. The second sent HTTP/1.1 with an explicit `Connection: keep-alive` request header. HAProxy still completed each probe independently. In this combination the header let Gunicorn finish the response without occupying its main thread in a synchronous graceful socket close. The test timed that close directly.

| Readiness probe in execution order | Local GET median | Remote GET median at 50 ms RTT | Gunicorn closes taking at least 100 ms |
| --- | ---: | ---: | ---: |
| Default close | 1,026.42 ms | 1,026.80 ms | 29 |
| Explicit keep-alive | 0.50 ms | 52.24 ms | 0 |
| Explicit keep-alive | 0.62 ms | 52.39 ms | 0 |
| Default close | 1,026.50 ms | 1,026.97 ms | 30 |

Each row covers 12 requests from each desk. Both ingress processes rejected traffic when both active-site workers failed HTTP readiness, when both simulated database members reported primary and when neither reported primary. Each routed again after a healthy writer appeared at B. These figures isolate HTTP forwarding. The integrated trial uses Fastpath’s database-backed `/management/gtg` for the same probe and keeps Patroni role checks on their own interval. Its independent database-free HTTP samples and authenticated ACK results show how the behavior transfers. Use `--app-probe close` for the old wire format in that trial. [Individual measurements](../bench/results/2026-12-03-gunicorn-haproxy-readiness.json)

To repeat the isolated comparison with a different worker or proxy release, run the four arms with both orders. The fixture checks both failure and restoration before reporting each arm.

```sh
python bench/ha_probe_trial.py --disposable-local --haproxy "$(command -v haproxy)" \
  --samples 24 --repeat 2 > ha-probes.json
```

## Measure a sender burst alongside two working desks

The sender trial compares two placements on the same healthy, asynchronous A-primary topology and 50 ms inter-site link. Each data site has two one-process workers, two threads per worker and two PostgreSQL application slots. In the shared placement both workers take both workloads. In the reserved placement each HAProxy routes webhooks to worker 2 and desk operations to worker 1 at the active site. Both pools retain HTTP readiness checks and writer-role gates.

With native pooling each worker gets one server connection. Shared PgBouncer uses one database pool with two connections per site. Reserved PgBouncer uses two database aliases pointing at the same Fastpath database, with a limit of one server connection per alias and site. The runner reads the pool sizes from PgBouncer, checks the application role’s four-connection limit and samples actual sessions on the writer. An asynchronous standby and the etcd-only witness are present throughout. The trial measures healthy service. Use the separate switchover trial for restoration and replay behavior across a promotion.

Run these commands in the same disposable environment as the switchover experiment. A smoke over both pooling methods and both layouts starts four independent clusters. The second invocation offers a longer burst with enough overlap to measure desk tails on many machines. Reverse the complete four-arm sequence with `--pool-order pgbouncer-first --layout-order reserved-first` on the second run.

```sh
python bench/ha_sender_burst.py --disposable-local --pg-bin "$(pg_config --bindir)" \
  --bursts 3 --events-per-burst 6 --interval-ms 250 --queue-depth 8 --senders 4 \
  --deadline 20 > sender-smoke.json

python bench/ha_sender_burst.py --disposable-local --pg-bin "$(pg_config --bindir)" \
  --bursts 16 --events-per-burst 16 --interval-ms 750 --queue-depth 32 --senders 6 \
  --duplicate-every 4 --desk-pause-ms 50 --deadline 120 > sender-full.json
```

The open-loop producer offers fixed-size bursts to a bounded FIFO. It records offered, queued, full-queue rejections, HTTP dispatch and HTTP completion separately. A deliberate replay carries the identical provider receipt and original source timestamp. Each west/east pair shares a resource name but uses distinct scoped credentials. The generic inbound mapper writes the provider receipt and timestamp through its normal production path. PostgreSQL generates separate receive IDs for each applied HTTP delivery. The observer reconciles canonical alert IDs, last receive IDs, counts, timestamps and tenant placement on both PostgreSQL members after an LSN fence. The two desks independently ACK fresh existing alerts and immediately read them back while the queue drains.

Review these fields together before picking a layout.

- `queue.peak_oldest_waiting_ms` measures the longest time an actually admitted item spent in the producer FIFO, with entry and exit recorded under the queue lock. `peak_oldest_unfinished_ms` includes HTTP service time. Queue overflow is counted explicitly and the producer continues offering at its scheduled rate.
- `queue.http_accepted` counts verified 201 responses. `receiver_persistence.confirmed_accepted_copies` counts accepted copies independently reconciled to the replicated database. The original API and provider receipt IDs, UTC send timestamps and individual HTTP outcomes are in `receipts`. Reconciliation happens after the run, so these results do not time each individual database commit.
- `desks_overlapping_burst` includes only ACK-plus-readback requests overlapping offered or outstanding sender work. Read both desk populations, the confirmed counts and the error counts before comparing tails. The runner omits p95 below 20 successful overlapping samples and p99 below 100.
- `observer`, `database_pools`, `role_cap` and `wal_samples` show whether a layout stays within the four-backend budget and what replication lag was visible. A run can pass with local queue drops. Compare drops, oldest age and verified throughput alongside desk latency before increasing the dispatch concurrency or queue limit. [Sender benchmark](../bench/ha_sender_burst.py)

The fixed-budget trial over two complete orders measured the cost of protecting desk ACKs during sender bursts. [Full sender results and offline verification](../bench/results/2026-12-03-ha-sender-burst.md)
