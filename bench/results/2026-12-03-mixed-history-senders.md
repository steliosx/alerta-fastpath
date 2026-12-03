# Reading 1,000 history entries while Zabbix and generic receivers ingest duplicates

On the integrated Fastpath source, an authenticated administrator and an ACME tenant each requested 1,000 history entries once per second. At the same time, one Zabbix sender and one generic Veeam-mapped sender each kept one HTTP request in flight. Enabling indexed history improved both desk latency and the rate at which senders received successful replies on this single hosted PostgreSQL 18.7 installation. [Exact application source](https://github.com/steliosx/alerta-fastpath/commit/b8bd741adaecc9a5a2874ee0d7c83933a8f73173) · [Hosted job](https://github.com/steliosx/alerta-fastpath/actions/runs/47042012994)

| 100,000 fixture alerts + 2 sender parents | Flat reads, original schema | Flat reads, two indexes | Indexed reads, two indexes |
|---|---:|---:|---:|
| Admin history median / p95 (ms) | 785.64 / 841.92 | 785.54 / 845.48 | 38.30 / 54.21 |
| ACME history median / p95 (ms) | 198.89 / 340.08 | 215.20 / 359.74 | 37.58 / 54.39 |
| Zabbix POST p95 / p99 (ms) | 26.89 / 34.66 | 26.72 / 37.34 | 12.23 / 30.19 |
| Generic POST p95 / p99 (ms) | 27.22 / 36.45 | 27.29 / 38.45 | 12.30 / 29.68 |
| Accepted duplicates / measured seconds | 6,323 / 48.06 | 6,104 / 48.08 | 8,764 / 44.37 |
| Accepted duplicates per second | 131.57 | 126.95 | 197.54 |
| Total physical WAL bytes | 52,819,936 | 52,983,448 | 4,696,496 |
| Mixed WAL bytes per accepted duplicate | 8,354 | 8,680 | 536 |

Installing the two indexes occupied 18,096,128 bytes and reduced accepted sender throughput by 3.5% with flat reads still active. With indexed reads active, the same authenticated receivers delivered 50.1% more accepted requests per measured second than on the original schema. Sender throughput improved in each of the six order permutations. The WAL interval includes the whole private PostgreSQL cluster while both workloads were active, including API-key accounting, request metrics and maintenance. The per-receipt figure cannot isolate the WAL for one sender transaction or establish a replicated-site RPO. [Computed summary](2026-12-03-mixed-history-summary.json) · [WAL attribution and fixed-offer controls](2026-12-03-mixed-wal-attribution.md)

## Workload and checks

- One wheel per fixture size ran in all three configurations, through the production Fastpath factory. The 100,000-alert wheel SHA-256 is `17c9b762fd2ee1a89eeea579f40932412cb5732a72749ed361ae35b852a14324`. PostgreSQL used private Unix sockets, 32 MiB shared buffers and warmup requests after a checkpoint. Gunicorn had one worker, four threads and four native database-pool slots. The alert table used the existing synthetic distribution of tenants, missing histories, late entries and up to 121 stored records. The request limit was 100 entries per parent.
- Each of the 18 phases began on a fresh physical database clone and a fresh worker. The three configurations ran in all six permutations. Each desk made eight scheduled requests per phase. Admin and tenant leads alternated by 250 ms. The summary includes client service time and delay from the scheduled offer until completion. Each sender was closed-loop, with a single outstanding POST and immediate resubmission after validation. Every timed offer succeeded. Sender intervals ended after the last scheduled read drained. Both senders had an in-flight request overlapping every measured read. The 1,000-alert smoke exercised all three configurations first.
- Every timed desk response matched a full byte digest of the corresponding authenticated flat response. Its ordered resource, value and occurrence-ID list was independently matched to the seeded SQL rows. ACME contained only ACME data, the administrator saw multiple tenants, and anonymous access was rejected. Each synthetic sender retained its own east-tenant parent, 100-entry history digest and strictly advancing duplicate counter. Successful receipt IDs were unique and the final receipt matched durable state. No outbound destination was configured.
- The synthetic sender histories preceded the visible pages. This models unchanged duplicates against a stable operator window. Follow up with real history appends, a changing result window, different reader arrival rates and asynchronous replay before applying these numbers to another deployment. The 48 reads per desk/configuration support a nearest-rank p95. One hosted runner provides no estimate of machine-to-machine variance. [Duplicate and write amplification work](https://github.com/steliosx/alerta-fastpath/issues/6) · [Multi-site qualification](https://github.com/steliosx/alerta-fastpath/issues/8)

The first attempt stopped at its correctness gate. Its synthetic history had a value differing from its parent, so the application correctly appended a value-change event. The passing fixture uses the real sender value and checks the retained history immediately after warmup.

## Reproducing the evidence

The benchmark-only branch includes the setup helpers. Use its locked environment and an unprivileged disposable host with PostgreSQL 18 binaries. Each invocation builds the exact application once and deletes the private cluster after verification. The published gzip files contain only synthetic control hashes, receipt counts, timings, WAL and configuration. [Benchmark source](https://github.com/steliosx/alerta-fastpath/blob/9e196cdf8a0998b7818744493c5553c15ae7534c/bench/mixed_history_senders.py) · [1,000-alert raw report](2026-12-03-mixed-history-1000.json.gz) · [100,000-alert raw report](2026-12-03-mixed-history-100000.json.gz)

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
python bench/mixed_history_senders.py --disposable-local --product b8bd741adaecc9a5a2874ee0d7c83933a8f73173 --rows 1000
python bench/mixed_history_senders.py --disposable-local --product b8bd741adaecc9a5a2874ee0d7c83933a8f73173 --rows 100000 > mixed-history.json
python bench/summarize_mixed_history.py mixed-history.json
```
