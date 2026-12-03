# When only the remote application path goes down

A healthy database can still leave operators at one site unable to work. This experiment disconnects site B’s HAProxy from both application workers on the site A writer for six seconds. Site A’s application paths, the asynchronous PostgreSQL stream, Patroni and all three etcd voters stay available. The two data sites and the etcd-only witness run in separate processes on one standard hosted runner. Private relays add a calibrated 50 ms round trip. Each site has a desk worker and a generic sender worker with one native database connection each. Both workers use the actual `/management/gtg` health route.

One client at each site continuously reads its ten-alert tenant queue and acknowledges a different west alert, then reads that alert back. The queue keys have different tenant scopes. The west action key must be denied access to an east control. Every request records its route, success or error, and wall duration. The fault fixture holds one upstream ACK response (HTTP 200) and one upstream generic event response (201) until both changes are visible on the writer. It then closes the private application links before the remote clients receive these responses. The old writer continues serving the local desk and two local provider controls.

Forty-eight additional provider IDs from both tenants try the remote route during the disconnect. Before replay, a healthy authenticated query through A checks the exact customer, resource, provider ID, source timestamp, event and duplicate count. One receipt was already committed and is skipped. The fixture replays only the IDs it found absent after their failed attempts had returned. Eight senders either take the next available item immediately or space submissions 50 ms apart. A WAL replay fence precedes independent inspection of every desk and sender row on both physical members. Every successful sender response must agree with the stored alert ID and receipt. This is a controlled replay experiment. A live deployment needs durable provider identity and a way to settle in-flight or indeterminate writes before retrying them.

## Reproduce

The `rehearsal` job runs both pacing modes once. `both-orders` runs four fresh clusters, reversing the order for the second pair. The workflow is manual and has a 25-minute job limit. The application is pinned at `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`.

```sh
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/stable-writer-app-link -f app_link=rehearsal
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/stable-writer-app-link -f app_link=both-orders
python bench/audit_ha_app_link.py bench/results/2026-12-03-ha-app-link.json.gz
```

Each phase includes complete requests only. Requests spanning a boundary keep their own bucket. Desk elapsed times include the application-level readback. The p95 is nearest rank and requires twenty successful observations in that operation, site and phase. Error counts remain visible when a phase has too few successes for a percentile. Sampled connection counts do not establish an instantaneous maximum. The experiment covers private HTTP application links on a stable writer. It does not exercise client TLS, provider networks, DCS partitions or database failover.

## Why readiness is measured separately

The first rehearsal deliberately retained a failed acceptance check. The remote sender was ready 2.46 s after the links reopened and drained its 48 pending receipts in another 0.38 s. The remote desk completed its first new ACK and readback at 4.17 s. The original fixture had assumed that completion of the sender backlog meant both workers were available. The independent audit recovered every stored write on both members, and the original verdict remains FAIL. The corrected fixture reports additional desk errors after the sender drains and requires a tenant-scoped read on the desk worker before opening the seven-second steady observation window. The actual operator recovery measurement still starts when the links reopen. [First rehearsal](https://github.com/steliosx/alerta-fastpath/actions/runs/47052666673) · [Raw summary](../bench/results/2026-12-03-ha-app-link-rehearsal.json.gz) · [Phase journal](../bench/results/2026-12-03-ha-app-link-rehearsal.jsonl.gz) · [Audit](../bench/results/2026-12-03-ha-app-link-rehearsal.audit.json)

## Four fresh clusters in both orders

The corrected hosted trial passed every gate. The measured remote round trip was 51.92–52.55 ms. The receiver-ready and first-new-ACK columns measure from link restoration. Drain measures from receiver readiness until all 48 provider submissions returned. The success gap spans the last fully observed operator action before the interruption and the first fully observed action started after restoration. [Hosted run at fixture 71e44f2](https://github.com/steliosx/alerta-fastpath/actions/runs/47053620262) · [Complete synthetic rows and timings, gzip](../bench/results/2026-12-03-ha-app-link.json.gz) · [Phase journal, gzip](../bench/results/2026-12-03-ha-app-link.jsonl.gz) · [Independent audit](../bench/results/2026-12-03-ha-app-link.audit.json)

| Order | Sender replay | Receiver ready | 48 sends drained | A first new ACK + read | B first new ACK + read | B gap between successes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Forward | Immediate | 2.46 s | 0.39 s | 0.12 s | 4.27 s | 10.50 s |
| Forward | 50 ms spacing | 2.61 s | 2.41 s | 0.04 s | 2.34 s | 8.56 s |
| Reverse | 50 ms spacing | 2.61 s | 2.41 s | 0.07 s | 2.35 s | 8.51 s |
| Reverse | Immediate | 2.61 s | 0.38 s | 0.10 s | 2.36 s | 8.48 s |

A’s desk completed 52 ACKs plus readbacks during each six-second cut, with p95 between 10.74 and 12.83 ms. All its queue requests also succeeded. B had zero complete successes for either operation inside the cut. Every arm subsequently completed its seven-second steady window at both desks with zero errors. Recovered ACK-plus-readback p95 was 12.63–15.64 ms at A and 116.41–118.13 ms at B. The sample included one slow remote desk return in the first immediate arm. Its second immediate arm recovered in the same range as the staggered arms. Two observations per pacing mode cannot establish a causal desk-recovery advantage.

| Stored effect across four runs | Independently verified result |
| --- | --- |
| Operator ACKs returning 200 | 1,092 stored once on both members. Of these, 1,090 also completed immediate HTTP readback. |
| Operator attempts without a returned success | Five still applied once, including all four intentionally withheld replies and one ordinary in-flight ACK. Another 340 left their west alerts open. |
| Provider effects | 200 returned 201, and four withheld responses also committed. The 192 initially absent IDs were replayed once. All 204 rows had their original tenant, timestamp and provider ID, and zero duplicates. |
| Unaffected tenant and writer | The east control stayed open with a single history entry. Site A stayed on timeline 1 with all three voters present. Each run sampled at most four total database connections. |

For this topology, monitor desk recovery with an authenticated read and action readback independently of sender readiness or primary health. Immediate replay drained these **48 proven-absent** events about two seconds sooner than fixed spacing. The experiment sets no production retry rate and covers neither an unknown in-flight write nor a larger backlog. A missing reply is reason to reconcile the operation before repeating it.

## Readiness interval and the cost of checking

A separate comparison holds the immediate 48-event replay, six-second outage, two-worker layout, and all writer-role checks fixed. Both HAProxy instances run the real `/management/gtg` against each of the four app workers. Only the application check interval changes, from 500 to 1,000 to 2,000 ms and back in reverse order. Every arm starts a fresh cluster with two consecutive good checks required for recovery and two bad checks required to mark a path down. The independent writer-role checks run every 500 ms in all six arms.

Eighteen seconds before opening the desks gives a quiet measurement of background probe load. PostgreSQL `pg_stat_statements` counts the typed boolean `SELECT true` under the application role, using a query ID identified independently under the observer role. The report also includes statement classes across the pool's complete check-out, query and return cycle. A Gunicorn post-request hook counts completed `/management/gtg` responses on each of the four workers. HAProxy's private read-only runtime sockets supply per-route health check failures, transitions to DOWN, and sampled states every 150 ms. Neither the HTTP counters nor the runtime sockets issue extra health checks. Only synthetic worker identity and numeric counts are retained.

A first instrumented run recorded six sets of valid database counts and HAProxy states. All six arms failed the paired HTTP-count gate because Alerta disabled the pre-existing Gunicorn access logger. The repeat uses the post-request counter, which also avoids logging regular queue and action requests. The initial run is excluded from the accepted comparisons. [Initial instrumentation run](https://github.com/steliosx/alerta-fastpath/actions/runs/47055560515)

```sh
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/stable-writer-app-link -f app_link=probe-intervals
python bench/audit_ha_app_link.py bench/results/2026-12-03-ha-readiness-periods.json.gz
python bench/audit_ha_probe_intervals.py bench/results/2026-12-03-ha-readiness-periods.json.gz
```

All six completed clusters passed both independent audits. The figures below show the range of the two observations at each interval. Healthy SQL workload includes all application-role queries on the writer database during the quiet period. The desk and receiver columns measure from the instant both remote application links were restored. [Hosted comparison at af0bd85](https://github.com/steliosx/alerta-fastpath/actions/runs/47057445425) · [Per-route counters, source samples and request rows](../bench/results/2026-12-03-ha-readiness-periods.json.gz) · [Phase journal](../bench/results/2026-12-03-ha-readiness-periods.jsonl.gz) · [Receipt audit](../bench/results/2026-12-03-ha-readiness-periods.audit.json) · [Probe audit](../bench/results/2026-12-03-ha-readiness-periods.probes.json)

| App check interval | Successful DB probes/s | All app SQL statements/s at idle | B desk marked down, from cut | B desk ACK plus readback, from restore | B sender ready, from restore |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 s | 3.78 | 26.4–26.5 | 2.14–3.95 s | 2.37–4.29 s | 2.46–2.47 s |
| 1 s | 7.28 | 50.8 | 1.98–1.99 s | 2.16–2.25 s | 1.26 s |
| 500 ms | 13.16–13.33 | 92.4–93.4 | 0.62–0.78 s | 0.82–1.04 s | 0.81 s |

Across the six 18-second quiet windows, the application workers reported exactly as many 200 responses as PostgreSQL recorded typed readiness queries. The quiet database saw approximately seven statements per successful health check. Its counters include `BEGIN`, the two session `SET` statements, the writer-validation query, `SELECT true`, `ROLLBACK` and `DISCARD ALL`. These are statement counts. Several statements can share a protocol round trip. The boolean readiness SELECT itself averaged 3.23–4.74 µs of server execution. That measure excludes database checkout, network time, worker occupancy and cleanup.

During each cut the local desk completed 51–52 ACKs plus readback and the remote desk had zero successes. Only the two deliberately cut remote HAProxy application routes recorded a transition to DOWN. All eight application routes had zero failed health checks and zero transitions to DOWN in the idle, pre-fault and recovered observation windows. Every writer-role counter stayed stable. The six clusters reproduced all 1,485 returned ACKs, seven further ACKs with uncertain client responses, and all 306 provider events on both physical members. The highest sampled database connection count was four in each cluster.

For a deployment targeting roughly one second for operator recovery after a transient application-path fault, the 500 ms check is worth qualifying first. It cost about 66 additional idle SQL statements per second across this layout versus 2 s. The 1 s check nearly doubled background SQL volume, and its two desk samples both exceeded two seconds. Two trials per setting on a dedicated runner do not establish an outage percentile or false-positive rate under jitter, overload or real WAN congestion. Compare recovery, failed health checks, worker occupancy and database headroom at the site's own load before choosing an interval.
