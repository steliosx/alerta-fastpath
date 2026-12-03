# A reserved desk worker during generic sender bursts

On this two-site, four-database-connection fixture, giving the desk a worker of its own cut ACK-plus-readback p95 by 29–49% in every paired comparison. The sender absorbed the cost. With shared workers it committed 17.0–18.7 copies/s and the oldest admitted copy waited 1.83–2.08 seconds in the client FIFO. Reservation lowered that rate to 14.1–14.9 copies/s and extended the longest wait to 2.28–2.58 seconds. This tradeoff held when the complete run order was reversed.

If an operator ACK has a latency target, test a reserved worker with the site's actual sender burst. If ingest freshness is more important, the shared layout gives a stronger starting point here. The fixture offered about 26.7 copies/s during the scheduled burst train. Every configuration filled the 32-item queue. Increasing its depth buys time for a brief spike and may increase the oldest outstanding age. Sustained rates above service capacity require more processing capacity, source backpressure or both.

Across eight independent clusters, 3,291 admitted HTTP deliveries returned 201 and reconciled to the same data on both PostgreSQL members. Those deliveries produced 2,611 alert rows and 680 duplicate copies. The generator rejected 1,829 of 5,120 offered copies at its own finite queue before HTTP dispatch. All 562 desk ACKs received 200 for PUT and GET and retained the expected customer, actor and history on both database members. All cross-tenant sampled reads returned 404.

## Results

A and B are the ingress sites. A hosted the writer. Each row is one separately bootstrapped cluster. Positive loss at the offered-load boundary is visible in the queue-full column. Each desk's sample count precedes its p95.

| Run | Pool / layout | Source copies offered | Queue full | Durable copies / distinct rows | Copies/s | Oldest queued / unfinished, ms | A ACK n / p95, ms | B ACK n / p95, ms | DB sessions | Peak sampled WAL gap, KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | native / shared | 640 | 202 | 438 / 345 | 17.4 | 2069 / 2568 | 31 / 1142.9 | 29 / 1229.8 | 4 | 6.1 |
| 1 | native / reserved | 640 | 274 | 366 / 296 | 14.1 | 2309 / 2791 | 41 / 617.4 | 41 / 622.5 | 4 | 5.9 |
| 1 | pgbouncer / shared | 640 | 182 | 458 / 359 | 18.1 | 1932 / 2293 | 29 / 1062.4 | 27 / 1102.6 | 4 | 7.0 |
| 1 | pgbouncer / reserved | 640 | 257 | 383 / 304 | 14.9 | 2280 / 2696 | 43 / 636.1 | 37 / 785.2 | 4 | 5.4 |
| 2 | pgbouncer / reserved | 640 | 267 | 373 / 300 | 14.5 | 2583 / 3001 | 42 / 714.0 | 37 / 752.0 | 4 | 5.8 |
| 2 | pgbouncer / shared | 640 | 169 | 471 / 370 | 18.7 | 1831 / 2296 | 29 / 1111.3 | 28 / 1142.0 | 4 | 6.1 |
| 2 | native / reserved | 640 | 273 | 367 / 296 | 14.2 | 2309 / 2765 | 42 / 624.0 | 41 / 634.0 | 4 | 5.4 |
| 2 | native / shared | 640 | 205 | 435 / 341 | 17.0 | 2075 / 2444 | 35 / 1016.5 | 30 / 1109.4 | 4 | 6.1 |

Realized remote-minus-local Patroni HTTP median differences ranged from 51.3 to 53.0 ms. Native reserved produced desk p95 of 617–634 ms across both desks and orders. PgBouncer reserved produced 636–785 ms. PgBouncer shared delivered the highest sender rate in both orders, 18.1 and 18.7 copies/s. None of the 16 individual desk populations reached the 100 successes required for reporting p99. Compare additional independent clusters before interpreting smaller differences between connection managers.

Both tenants had 256 distinct provider IDs per arm. The deterministic replay schedule sent all 128 deliberate replays per arm with the west key through site A. This mix exercises duplicate accounting and tenant isolation. For an east/west fairness decision, alternate the tenant and ingress of replay bursts in a separate experiment.

## What ran

Each trial started four fresh PostgreSQL/Patroni clusters, one for each worker and pool combination. Sites A and B each had an HAProxy, two Gunicorn processes with one worker and two threads each, a PostgreSQL data member and an etcd voter. Site C supplied the third etcd voter. Site A remained the writer. Both HAProxy routes checked the writer role and the real application readiness endpoint. Remote HTTP, SQL, streaming and DCS peer paths used loopback relays configured for 50 ms RTT. Replication was asynchronous.

In the shared layout, both workers at the active site handled desk and receiver requests. In the reserved layout, HAProxy sent ordinary API traffic to one worker and webhooks to the other. Native pooling allowed each of the four workers one database connection. Transaction pooling disabled the native pool and granted two database sessions to each site's PgBouncer. The reserved version split those two sessions equally between desk and sender aliases. The application database role enforced the same four-connection limit in every arm. Health probes continued to use the application throughout. Observer connections used a separate role.

Two west-tenant desks used authenticated PUT ACK plus GET readback on a fresh alert each time, pausing 50 ms between completed operations. One desk entered locally through A and the other through B. Concurrently the sender offered 32 bursts 750 ms apart. Each burst contained 16 logical events. Every fourth event was offered a second time with the same immutable provider receipt, original UTC timestamp and payload. This produced 512 logical events and 640 transmission attempts per arm. The generator admitted requests to a bounded FIFO of 32, with six HTTP dispatchers, and counted queue-full offers immediately. East and west had separate keys and shared resource names. The trial seeded 4,803 desk/decoy rows before each measured arm.

“Oldest queued” is the maximum time an admitted copy waited in the generator FIFO. “Oldest unfinished” includes its HTTP service time. A 201 counted only if the response matched the original source, tenant and route. After the sender drained, the observer fenced standby replay and reconciled both datasets against the provider receipt, UTC timestamp, tenant, canonical alert ID, generated receive IDs and duplicate count. The raw evidence contains the individual deliveries, desk attempts, WAL observations, replicated row values and separate row digests for A and B. The dual-member reconciliation verifies eventual persistence at the fence. This workload did not promote either database.

Nearest-rank desk p95 includes only confirmed operations overlapping at least part of the sender workload, with a minimum of 20 samples per desk and arm. The generator stopped offering new work on schedule and the throughput denominator includes the drain. The WAL figure is the largest sampled gap in bytes, measured roughly every 250 ms. The two run orders reverse all four arms. They supply two cluster observations per treatment. Local background work, fixed RTT, a single provider profile, CPU quota and one-host emulation limit how far the comparisons generalize.

## Environment and provenance

All eight arms used exact source `4b08424d0e123efb9a1cebf8b7b9fe9fc2452958`. The last commit changing the application directory was `9c61db573403f54f31ee52426501a3f7a71d2bab`. The trial used Python 3.12.16, Gunicorn 27.0.1, PostgreSQL 18.6, Patroni 4.1.5, etcd 3.7.2, HAProxy 3.4.7 and PgBouncer 1.26.0.

Both trials ran on the same eight-logical-CPU Linux laptop. A transient cgroup capped the full stack at two CPUs, 1,800 MiB RAM, zero swap and 400 tasks. Peak group memory was 701.0 and 669.8 MiB, respectively. Neither run hit a memory pressure or OOM event. Both observed 139 tasks at peak. A separate operator shift was active with a 20-second pacing interval. A small search smoke overlapped the first 36 seconds of the forward trial, and a separate switchover comparison finished around 04:37 UTC. The reverse trial had no concurrent full HA comparison. Host processes and OS scheduling still shared the laptop. [Per-run resource telemetry](2026-12-03-ha-sender-resources.json)

| Evidence | Uncompressed bytes | Uncompressed SHA-256 | Gzip SHA-256 |
| --- | ---: | --- | --- |
| [forward](2026-12-03-ha-sender-forward.json.gz) | 2,601,351 | `7cde924660fda6d7321d836b293f4a52953ef641f08922236a842947b1096edf` | `0196cfd06aa0805c1764b4a57270da030f184ca5d2659d091ceb9997315157a3` |
| [reverse](2026-12-03-ha-sender-reverse.json.gz) | 2,606,202 | `b3491fa638396451f0086899e6235a1db55229b842279bf50f8df106091b38d1` | `07eda9c29fce1d5bcd13cda93b7ac4cb4275656e9251149b8b78695d471acf0f` |

## Reproduce or audit the evidence

Check out the recorded benchmark source and use the local trial prerequisites in [Dual-site deployment](../../docs/dual-site.md). On a machine with the PostgreSQL server and client binaries, Patroni, etcd, HAProxy and PgBouncer available, the following Bash commands exercise both orders. Set `TMPDIR` to a private disk-backed directory with room for the PostgreSQL and etcd data. Apply a common CPU and memory budget to every child process for both runs. The controller's `--private-logs` option is optional and requires a previously unused directory.

```bash
common=(--disposable-local --pg-bin "$(pg_config --bindir)" --pool both
        --bursts 32 --events-per-burst 16 --interval-ms 750 --queue-depth 32 --senders 6
        --duplicate-every 4 --desk-pause-ms 50 --deadline 120 --rtt-ms 50)
python bench/ha_sender_burst.py "${common[@]}" --pool-order native-first --layout-order shared-first > forward.json
python bench/ha_sender_burst.py "${common[@]}" --pool-order pgbouncer-first --layout-order reserved-first > reverse.json
python bench/audit_sender_burst.py forward.json reverse.json
```

The saved evidence can be audited offline using only the Python standard library.

```bash
python bench/audit_sender_burst.py bench/results/2026-12-03-ha-sender-{forward,reverse}.json.gz
```
