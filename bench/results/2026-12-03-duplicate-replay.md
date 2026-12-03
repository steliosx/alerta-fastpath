# Physical standby replay during duplicate webhook bursts

For two sites with a constrained replication link, retaining the existing 100-entry duplicate history cut generated WAL by 95.7–96.1%. After the 64th authenticated HTTP reply, the standby took another **5.34–5.40 seconds** to replay the control's final commit fence. With the proposed change it reached that fence **within 28 ms** in all four deep-history comparisons. The one-entry histories produced almost identical WAL and caught up within 42 ms on both versions. The deep-history HTTP medians were 15.67–16.12 ms across all versions and orders.

All 1,024 measured requests returned 201 with the expected canonical ID, tenant, ordered duplicate count, unchanged full history and a fresh receive ID. Every primary target row matched its physical standby after replay. Both versions preserved the untouched same-resource alert in the other tenant. Each of the 16 cases also checked that both cross-tenant API reads returned 404. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47040415161)

## Matched samples

Each cell shows control → candidate on PostgreSQL 18.7. WAL and gap columns use bytes. The fence column gives the observed lower–upper interval in milliseconds after the last confirmed sender response. Each per-arm burst contains 64 requests, after two warm-ups.

| Run | Receiver | History entries | Generated WAL, B | Peak sampled flushed-to-replay gap, B | Final fence delay, ms | HTTP median, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Forward | Generic | 1 | 28,992 → 28,968 | 2,688 → 2,712 | 9–34 → 14–39 | 4.88 → 4.81 |
| Forward | Generic | 100 | 831,472 → 32,656 | 701,704 → 1,040 | 5338–5363 → 0–23 | 15.93 → 15.67 |
| Forward | Zabbix | 1 | 32,064 → 32,064 | 3,008 → 3,104 | 11–37 → 14–39 | 4.85 → 4.82 |
| Forward | Zabbix | 100 | 837,048 → 35,736 | 706,400 → 1,136 | 5353–5379 → 0–20 | 16.12 → 15.71 |
| Reverse | Generic | 1 | 28,960 → 28,992 | 2,712 → 2,688 | 17–42 → 12–38 | 4.78 → 4.81 |
| Reverse | Generic | 100 | 831,416 → 32,656 | 701,648 → 1,128 | 5357–5382 → 2–28 | 15.72 → 15.68 |
| Reverse | Zabbix | 1 | 32,064 → 32,064 | 3,096 → 3,008 | 13–38 → 13–38 | 4.82 → 4.85 |
| Reverse | Zabbix | 100 | 837,040 → 35,760 | 706,400 → 1,232 | 5376–5402 → 0–18 | 15.82 → 15.78 |

At 100 entries, the initial implementation generated more than 800 KiB per burst, leaving as much as 690 KiB flushed on the primary and still pending on the standby. The candidate held that peak to 1,232 bytes or less. One-entry generic bursts differed by 32 bytes or less within each order and the Zabbix totals matched exactly. All cases reached the same respective receive and replay fences in the same observation interval. Smaller timing differences between receipt and apply may fall within the 25 ms sampling period and SQL observation overhead.

## How the trial works

The experiment boots a private primary and takes a physical base backup over a local socket. It starts a real hot standby and directs its only WAL receiver through a loopback relay. The relay injects 25 ms propagation each way and limits primary-to-standby throughput to 128 KiB/s. Both before and after every burst, the primary must see one asynchronous streaming replica and the standby must report the relay as its WAL source. The operator/API and primary SQL paths are local. The primary uses `synchronous_commit=on`, which waits for local commit durability with this asynchronous standby configuration.

Calibration ran through the same relay before streaming. A seven-query median added 52.74 ms on both fresh clusters. Two 256 KiB PostgreSQL response payloads per cluster measured 127.85–127.95 KiB/s after subtracting the small-response RTT. The base backup, cluster setup and calibration are excluded from the measured workload.

Every route, history depth and source received a dedicated database cloned from the same seed. Each seed held independent east and west alerts for the same resource. One sequential east sender submitted an unpaced burst to the real generic mapper or Zabbix webhook. Each case checkpointed, warmed the duplicate path twice, then fenced replay before starting. A second run created a fresh PostgreSQL cluster and repeated all eight arms in the opposite order. The exact control was `f2caa7c2f9246040aea1c8f18960d3165227f2b6`, the candidate was `5989e46670df64e9fc5a363a81be4c4d3c85d09a` and the benchmark fixture was `4a551a51d99d1937eddc3c530c3932d32697f4ef`. The checkout check permits only the intended PostgreSQL backend difference between the two application trees. [Original duplicate-history comparison](2026-12-03-duplicate-history.md)

The observer compares the primary insertion positions bracketing each burst to calculate generated WAL across the cluster, including unrelated WAL produced during that interval. Its local connections sample primary insert and flush positions and standby receive and replay positions. After the final authenticated response, it records the primary flush LSN and waits for the standby to receive and replay that exact position. The final SQL comparison checks the whole row digest, binary history digest, count and last receive ID for both tenants. Reachable LSNs and matching rows establish catch-up for these observed bursts. Promotion, an unplanned outage, WAN jitter, a continuously backlogged primary and production RPO require separate tests.

## Reproduce and verify

Use the project CPython 3.12 environment with PostgreSQL 18 server and client binaries and PgBouncer available to the shared lab bootstrap. Set `FASTPATH_PG_BINDIR` if `pg_config` points to a different binary directory. The application’s native pool serves these HTTP requests. The runner needs private loopback sockets, disk space for a base backup and permission to start its own local services.

```bash
python bench/duplicate_replay.py --disposable-local --requests 64 > forward.json
python bench/duplicate_replay.py --disposable-local --requests 64 --reverse > reverse.json
python bench/audit_duplicate_replay.py forward.json reverse.json
```

You can audit the retained results using the Python standard library. The auditor recomputes the LSN deltas, observed gap peaks and receive/replay intervals. It also checks all receipt counts and the final tenant-scoped state recorded by the runtime comparison.

```bash
python bench/audit_duplicate_replay.py bench/results/2026-12-03-duplicate-replay-{forward,reverse}.json.gz
```

| Raw evidence | Uncompressed bytes | Uncompressed SHA-256 | Gzip SHA-256 |
| --- | ---: | --- | --- |
| [forward](2026-12-03-duplicate-replay-forward.json.gz) | 224,473 | `90f27f9766c410f030cb2661141c4d874fd7b04d0d925339507f8b8d8c08edaa` | `681492dfb5d17364534a3fd9a862950ad54b9231fa8b8ceb7f575f6a7356f825` |
| [reverse](2026-12-03-duplicate-replay-reverse.json.gz) | 224,486 | `4464e763e5feaa007dfdf9a037da183a33027c9d2d84ee42dd04e7709285a1bd` | `71b1e32428e26357ae80bee0beec4973debe99c8c2bfdb30374a6d18cf4f22e5` |
