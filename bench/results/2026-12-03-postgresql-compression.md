# PostgreSQL TOAST compression for deep alert histories

The same 100-entry history occupied **1,614 bytes with pglz and 1,988 bytes with LZ4** on both PostgreSQL releases. LZ4 used 23% more space for those values. Both codecs served about 51 deep ACK-and-readback pairs per second, and application CPU was about 21 ms per pair. Choosing LZ4 for faster desk responses has little support in this workload. [Hosted trial](https://github.com/steliosx/alerta-fastpath/actions/runs/47049658294)

Across 100,000 alerts, PostgreSQL reported 61,942 compressed history values with either codec. The other 38,058 histories were uncompressed or NULL. The total alerts relation including TOAST and indexes occupied 144,351,232 bytes with pglz and 152,739,840 bytes with LZ4 on both releases, a difference of 8.0 MiB (5.8%). Logical target histories and response semantics matched throughout.

## Resource use for a confirmed transition and full readback

Storage is mean stored history value bytes before the ACK. WAL includes both requests after an explicit checkpoint. Worker and DB CPU are milliseconds per completed pair. Throughput uses measured wall time under four concurrent clients.

| PG | Codec | Starting entries | Stored bytes | WAL bytes / pair | DB CPU ms | Worker CPU ms | Pairs/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 18 | pglz | 1 | 136 | 56,163 | 5.04 | 10.29 | 116.4 |
| 18 | lz4 | 1 | 136 | 55,181 | 5.04 | 10.31 | 113.7 |
| 19 | pglz | 1 | 136 | 56,415 | 5.85 | 10.23 | 114.8 |
| 19 | lz4 | 1 | 136 | 55,299 | 5.46 | 10.06 | 117.3 |
| 18 | pglz | 100 | 1,614 | 27,929 | 7.02 | 21.21 | 51.2 |
| 18 | lz4 | 100 | 1,988 | 51,213 | 7.10 | 21.10 | 51.2 |
| 19 | pglz | 100 | 1,614 | 26,934 | 7.60 | 21.15 | 50.9 |
| 19 | lz4 | 100 | 1,988 | 51,551 | 7.56 | 21.23 | 50.8 |

The 1-entry values were physically uncompressed in every cell, 136 bytes before and 272 bytes after ACK. They still generated 55–56 kB of WAL per confirmed pair after the checkpoint. That provides a control for how much this measurement depends on pages touched, indexes, auth and receipts as well as the alert value. PostgreSQL CPU for the deep workload fell in a narrow 7.0–7.6 ms/pair range, while application CPU approximately doubled from shallow to deep on both releases. Database CPU includes the private server's background processes.

## HTTP latency

Values are milliseconds over 480 calls per endpoint in each cell. The summary script also reports p99 by repeat; for example, the PG19 pglz deep readback p99 was 59.1 ms in one repeat and 34.1 in the other. Each cell shares one runner across the two repeats.

| PG | Codec | Entries | ACK p50 | ACK p95 | ACK p99 | Full read p50 | Full read p95 | Full read p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 18 | pglz | 1 | 22.9 | 27.8 | 29.8 | 10.6 | 14.3 | 16.3 |
| 18 | lz4 | 1 | 22.6 | 28.0 | 34.6 | 11.3 | 16.7 | 24.2 |
| 19 | pglz | 1 | 22.9 | 28.1 | 30.3 | 11.3 | 15.2 | 17.2 |
| 19 | lz4 | 1 | 21.3 | 26.3 | 30.4 | 12.0 | 16.1 | 17.5 |
| 18 | pglz | 100 | 52.2 | 61.0 | 67.5 | 24.6 | 31.5 | 35.1 |
| 18 | lz4 | 100 | 52.3 | 63.0 | 69.1 | 24.3 | 31.6 | 36.2 |
| 19 | pglz | 100 | 53.1 | 63.0 | 66.7 | 24.0 | 31.5 | 38.0 |
| 19 | lz4 | 100 | 53.3 | 62.7 | 73.7 | 24.0 | 31.2 | 34.4 |

## Workload and measurements

One installed Fastpath wheel at `4277a04969847153e88880839db7a62089ea5a07` ran against PostgreSQL 18.7 and 19.0. Each release used pglz and LZ4 with JIT off. The trial loaded the same 100,000 deterministic alerts after setting the codec on each disposable cluster. It read the actual compression method for every fixture history and recorded main table, index and TOAST relation sizes. PostgreSQL's `pg_column_size` measures stored value bytes; relation sizes include page and index overhead. [Application](https://github.com/steliosx/alerta-fastpath/tree/4277a04969847153e88880839db7a62089ea5a07)

Each measured phase used a fresh physical database clone. It selected the same 240 Acme alert IDs and either the first history entry or the first 100. The driver checked that every shallow target was uncompressed and every deep target actually used the assigned codec. Each of four concurrent clients issued one authenticated replay-safe ACK per distinct alert and immediately performed an authenticated GET of the full updated alert. Shallow histories grew from one entry to two. At the configured 100-entry cap each deep alert kept its most recent 99 original entries plus the new ACK.

The driver compared a logical digest of all 240 starting IDs and histories across every setting. A database read after the calls checked the new entry, all retained entries and the exact completed receipt count. Replaying one identical intent returned 200, changing its text returned 409 and a cross-tenant read returned 404. The counterbalanced repeat reversed both cell order and shallow/deep order. Each of the eight version/codec/depth combinations has 480 distinct ACKs and 480 matching reads over two phases.

CPU, WAL and throughput use a confirmed ACK plus its full readback as one unit. Linux process ticks include the Gunicorn serving worker or the dedicated PostgreSQL postmaster and its descendant processes respectively. The PostgreSQL WAL insertion-position delta brackets just the timed traffic after a checkpoint and before the additional replay/conflict verification. It includes the auth, receipt, alert, index and metrics work performed by the application. The driver used four closed-loop clients on one machine; the sender mix and fixed offered load from the [separate release-default trial](2026-12-03-postgresql-18-19.md) are a different workload.

## Where the WAL bytes went

A second hosted run repeated the eight cases in two checkpoint conditions and verified another 3,840 ACKs and full readbacks. PostgreSQL's `pg_walinspect` reconciled all recorded page-image bytes by both record and relation. The bracket starts after the fixture is reshaped and its initial reads finish. One clone took an explicit checkpoint immediately before writes; its matched clone continued from the pages already touched by reshaping. This is a controlled checkpoint contrast. Long-running steady-state behavior depends on the deployment's actual page reuse and checkpoint cadence. [WAL run](https://github.com/steliosx/alerta-fastpath/actions/runs/47050512758) · [PostgreSQL WAL inspection functions](https://www.postgresql.org/docs/current/pgwalinspect.html)

| Major / codec | Depth | After checkpoint, WAL / FPI bytes per pair | After reshape, WAL / FPI bytes per pair | After reshape, non-FPI record bytes per pair |
| --- | ---: | ---: | ---: | ---: |
| 18 / pglz | 1 | 56,196 / 52,612 | 26,664 / 23,129 | 3,382 |
| 18 / lz4 | 1 | 55,250 / 51,729 | 25,762 / 22,281 | 3,331 |
| 19 / pglz | 1 | 56,328 / 52,646 | 26,919 / 23,303 | 3,459 |
| 19 / lz4 | 1 | 55,394 / 51,770 | 25,945 / 22,378 | 3,412 |
| 18 / pglz | 100 | 28,034 / 21,623 | 6,401 / 419 | 5,897 |
| 18 / lz4 | 100 | 51,775 / 45,704 | 20,647 / 14,830 | 5,673 |
| 19 / pglz | 100 | 26,851 / 20,544 | 6,852 / 487 | 6,277 |
| 19 / lz4 | 100 | 50,855 / 44,897 | 21,257 / 15,330 | 5,779 |

For the deep PG19 targets after reshaping, LZ4 used 21,257 WAL bytes per pair and pglz used 6,852. Full-page images accounted for 15,330 and 487 bytes respectively. Ordinary record payload was actually slightly smaller with LZ4 (5,779 vs 6,277 bytes). The `alerts` heap alone contributed 14,986 LZ4 full-page-image bytes per pair in that cell. PG18 showed the same pattern. This ties the observed WAL difference to page layout and which pages needed images. Operators comparing WAN replication cost should measure the exact history distributions, physical table layout and checkpoint interval they intend to operate. The raw record separates image bytes, other record bytes and WAL framing. [Raw WAL inventory](2026-12-03-postgresql-compression-wal.json.gz) · [Exact attribution fixture](https://github.com/steliosx/alerta-fastpath/tree/0fdc0cdc0a788f855b0d2f13e0f3f44f9e3bfa37)

## Reproduce

Use the [exact manual workflow and fixture](https://github.com/steliosx/alerta-fastpath/tree/156e7803092bb0d5599a8d30d38c05ebd1afdd2b) with its locked Python environment and both exact PostgreSQL server packages. Run `python bench/postgres_compression.py --disposable-local` on disposable Linux, then use `python bench/summarize_pg_compression.py bench/results/2026-12-03-postgresql-compression.json.gz` in the evidence checkout. The [raw record](2026-12-03-postgresql-compression.json.gz) preserves individual HTTP times, response sizes, seed storage inventory, physical WAL and database/application CPU on each repeat.
