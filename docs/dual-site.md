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

### Unplanned writer loss with a known asynchronous replication gap

The one-shot Linux trial in [ha_site_loss.py](../bench/ha_site_loss.py) disconnects the disposable WAL relay, records an acknowledged write during the gap and then abruptly removes the old writer. It uses two data sites, two Fastpath instances per site, HAProxy and a three-voter etcd cluster. Site C hosts the witness. The two desk ingress paths stay up so both operators' recovery can be measured. The failure targets site A's database, Patroni and etcd voter. A complete site power or network outage would also interrupt its desk ingress.

From a clean checkout, use the same Fastpath environment, disposable binaries and normal host resource guards as the switchover trial. Run a single arm. The native arm does not require PgBouncer. Capture the JSON and exit code. The budget for the exercise is four minutes plus cleanup. On a prepared laptop, allow roughly one to three minutes. Startup and election time depend on the host.

```sh
python -m unittest discover -s fastpath_tests -p 'test_ha_*.py'
python bench/ha_site_loss.py --disposable-local --pg-bin "$(pg_config --bindir)" \
  --arm native --rtt-ms 40 > unplanned-native.json
```

The client first checks a successful ACK from each desk and waits for both to replicate to B. It closes the single A-side WAL relay, including its active stream, while regular SQL and HTTP continue. Both WAL endpoints must report the disconnection. One more ACK receives an HTTP 200 and a correct readback. A second client deliberately discards its reply after an independent observer finds its exact ACK history on A. These two labelled writes use distinct IDs. The script records both sites' positions immediately before the crash, including B's last received-and-flushed WAL position and its separate replay position. The WAL byte gap includes every WAL record between those positions.

The lab kills its original A Patroni and etcd process handles and immediately stops the pinned private postmaster. It requires all three listeners to close and must then observe B still in recovery. B must subsequently win the election on a newer PostgreSQL timeline. Both B and C must independently serve linearizable etcd reads of the new leader with A offline. The trial stops on an inconclusive fencing observation. The only injected fault surfaces are handles owned by this disposable process. Its timing excludes private network provisioning, lost end-user connectivity and production fencing infrastructure.

Each desk issues distinct ACKs with its own clock during failover. `first_correct_put_and_read_ms` measures the first finished ACK and correct same-alert read served through B after the loss trigger, including request and scheduling delay. `on_old_writer`, `on_standby_before_fence`, `on_new_writer` and `cutover_receipts` separate returned 200s from missing replies and other HTTP outcomes, and reconcile tenant, status, actor, exact history text and count for each ID. A different tenant's row must retain its full fingerprint and remain hidden at both desks. `DEMONSTRATED_ASYNC_ACK_LOSS` means the new timeline preserved the healthy pair but lost the exact confirmed gap write and the independently observed write with a discarded reply. `total_returned_200_lost_ids` also includes any confirmed old-site requests lost during the cutover. Repeating this controlled gap can characterize recovery bounds under stated conditions. It cannot estimate the probability of losing a normal production write.

### Observed recovery and lost ACKs on December 3, 2026

Both independent cold clusters lost an ACK that had returned HTTP 200 and had already been read back from A. In each trial A accepted that ACK after its replication link was cut. B's last durably received WAL position stayed still while A generated 3,280 further WAL bytes. After B promoted, it held the original open alert with exactly its seed history. The two ACKs replicated before the cut survived, and the east tenant's alert stayed unchanged and hidden from both west desks. [Native receipts and timings](../bench/results/2026-12-03-unplanned-site-loss-native.json) · [PgBouncer receipts and timings](../bench/results/2026-12-03-unplanned-site-loss-pgbouncer.json)

| Observation | Native pool | PgBouncer transaction pool |
| --- | ---: | ---: |
| WAL link cut to failure trigger | 0.384 s | 0.436 s |
| Old A fenced, with B observed still in recovery | 0.043 s | 0.035 s |
| B first observed serving Patroni primary status | 22.673 s | 22.914 s |
| B first observed on a writable SQL timeline | 22.829 s | 23.224 s |
| First completed correct ACK and read through desk A | 27.270 s | 36.474 s |
| First completed correct ACK and read through desk B | 26.511 s | 36.291 s |
| Cutover requests returning 200 / 500 / 503 / no response | 2 / 1 / 70 / 0 | 2 / 1 / 90 / 1 |

Times after the first row are measured from the original writer loss trigger. Both survivors read B as the new etcd leader, and PostgreSQL advanced from timeline 1 to 2. A pilot exposed a short period in which Patroni already answered its primary endpoint while PostgreSQL was completing recovery. The completed fixture measures SQL readiness and a full desk mutation plus readback separately. The local trials used PostgreSQL 18.6, Patroni 4.1.5, etcd 3.7.2, HAProxy 3.4.7, Gunicorn 27.0.1 and a target 40 ms emulated WAN round trip. The PgBouncer arm used 1.26.0. Each column is one election. More independently timed failures are needed to compare recovery distributions across pool configurations.

Two distinct failure outcomes matter when an operator considers retrying:

- In each arm the scripted client discarded a reply for an ACK independently seen on A. Its history was absent from B after promotion, just like the confirmed gap ACK.
- During the PgBouncer cutover, a separate operator request timed out after 3.003 s. Its alert on the new writer contained the exact ACK once, despite the client receiving no response. All 91 HTTP 500/503 responses in that cutover and all 71 in the native cutover left their target alerts untouched. Reconcile the specific action on the new primary before retrying an uncertain mutation. Treat an asynchronous primary's returned 200 as proof of its local transaction at the time of the response.
