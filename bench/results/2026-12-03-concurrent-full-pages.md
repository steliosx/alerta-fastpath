# Eight operator desks sharing one million alerts

On a four-vCPU PostgreSQL 18.7 host, parallel aggregation made a broad desk much faster in isolation. Once four broad desks and four quiet desks refreshed together, the same choice cost the quiet desks latency. At 32 scheduled pages/s, the coherent query with paired counts took **131.2 ms p95** for the broad desk with either zero or two workers allowed per gather. The quiet desk took **18.7 ms** with zero and **36.0 ms** with two. Every one of the 3,072 scheduled pages completed and passed the tenant, cutoff and full-response checks. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47093234359) · [Raw JSON, compressed](2026-12-03-concurrent-full-pages.json.gz)

For a similarly sized shared host, start the pilot with coherent first pages and paired counts, then compare the parallel worker allowance using **both** a small and a large tenant refreshing at the same time. At 32/s, switching coherent counts from ordinary to paired with a fixed allowance of zero improved the broad p95 from 151.3 to 131.2 ms. The quiet p95 went from 17.9 to 18.7 ms. Sites that prioritize infrequent, isolated large reports can reach the opposite conclusion. The broad coherent paired page alone fell from a median of 89.3 to 46.9 ms when two workers were allowed.

## Full first-page latency under mixed demand

Each cell combines the two opposite-order visits. Each p95 is the nearest rank among 96 successful HTTP responses for that tenant and offered rate. The rate is the total across eight desks. All 192 offers in every configuration and rate completed, with zero busy-tab skips, HTTP errors or timeouts.

| List and count query | Workers per gather | Broad p95 at 8/s | Quiet p95 at 8/s | Broad p95 at 32/s | Quiet p95 at 32/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Split, ordinary | 0 | 155.7 ms | 17.7 ms | 157.4 ms | 16.1 ms |
| Split, ordinary | 2 | 157.6 ms | 17.6 ms | 155.9 ms | 16.8 ms |
| Split, paired | 0 | 132.3 ms | 17.0 ms | 133.4 ms | 18.7 ms |
| Split, paired | 2 | 125.7 ms | 34.0 ms | 126.8 ms | 29.6 ms |
| Coherent, ordinary | 0 | 156.6 ms | 16.4 ms | 151.3 ms | 17.9 ms |
| Coherent, ordinary | 2 | 155.3 ms | 19.2 ms | 155.4 ms | 18.3 ms |
| Coherent, paired | 0 | 135.8 ms | 19.7 ms | 131.2 ms | 18.7 ms |
| Coherent, paired | 2 | 131.3 ms | 43.2 ms | 131.2 ms | 36.0 ms |

Split pages use a count statement and a page statement. Coherent pages use one statement for both and read the same PostgreSQL snapshot. Ordinary counts use status and severity grouping sets over matching rows. Paired counts aggregate by the pair first, then sum the groups for exact totals. This seed has only two status/severity pairs. With 32 scheduled pages/s, the two visits of coherent paired cap 0 had broad p95s of 131.1 and 131.2 ms, and quiet p95s of 16.8 and 18.7 ms. For cap 2, broad p95s were 132.2 and 128.4 ms and quiet p95s were 31.2 and 36.7 ms. The quiet-tenant cost appeared in both visits.

## What PostgreSQL did

The 32/s columns give requested and actually launched worker instances **summed across 192 pages**, plus the largest number of simultaneously active parallel workers seen by a separate sampler. The serial column gives the median of eight full-cutoff requests per tenant on the same host.

| List and count query | Workers per gather | Solo broad / quiet median | Workers requested / launched at 32/s | Peak observed |
| --- | ---: | ---: | ---: | ---: |
| Split, ordinary | 0 | 98.59 / 4.11 ms | 0 / 0 | 0 |
| Split, ordinary | 2 | 97.45 / 4.14 ms | 0 / 0 | 0 |
| Split, paired | 0 | 89.12 / 4.01 ms | 0 / 0 | 0 |
| Split, paired | 2 | 45.79 / 3.96 ms | 192 / 168 | 7 |
| Coherent, ordinary | 0 | 98.68 / 4.79 ms | 0 / 0 | 0 |
| Coherent, ordinary | 2 | 97.64 / 4.48 ms | 0 / 0 | 0 |
| Coherent, paired | 0 | 89.33 / 4.38 ms | 0 / 0 | 0 |
| Coherent, paired | 2 | 46.86 / 4.40 ms | 192 / 169 | 7 |

On solo, full-cutoff paired requests with cap 2, all 16 requested workers launched over eight broad pages. The quiet query requested zero. Under the mixed 32/s coherent workload, PostgreSQL launched 169 of the 192 requested worker instances and a worker was active in about 60% of the 40 ms activity snapshots. The quiet request shared capacity with these parallel aggregations. The measurements establish the latency trade-off on this host. Isolating CPU scheduling from other shared resources requires a separate experiment.

The SQL counters reconciled to 1,536 combined reads, 1,536 split count reads and 1,536 split page reads. No tracked statement wrote a temporary block. Tracked shared buffer visits were about 1,873 per completed page across both customers, rising to 1,882 for the parallel paired plans. On solo full-cutoff ordinary pages at cap 2, split/coherent medians were 97.45/97.64 ms broad and 4.14/4.48 ms quiet, compared with 97.2/98.2 and 4.2/4.6 ms in the earlier independent PG18 trial. [Prior million-alert study](https://github.com/steliosx/alerta-fastpath/blob/41e5fb6e1109ac88361d47e9c172af4875eaeeb1/bench/results/2026-12-03-page-scale.md)

## Workload and limits

Eight independently authenticated desks shared one indexed million-row database. Four users saw a 600,000-alert customer and four saw a 10,000-alert customer. Another 390,000 alerts belonged to a third customer. Each fourth offer used an earlier receipt cutoff, with 599,990 and 9,999 visible alerts. The public `GET /alerts` first page returned ten full alert records, exact status/severity distributions, pagination and total. A separate database query established tenant membership, exact counts, leading IDs and order for each cutoff. Every timed response had to match the complete JSON digest for its scope/cutoff. The full-cutoff digests came from the prior million-alert run. A checked serial response in this fixture supplied the earlier-cutoff digests. Responses ranged from 8,448 to 8,477 bytes.

Each of the 16 visits started with four warmup and 16 measured sequential HTTP requests. The concurrent phase scheduled 12 waves at 8 or 32 offers/s, with eight desks staggered over 73 ms per wave and at most one outstanding request per desk. If a tab was busy at its next offer, the driver would record a skipped refresh. Accepted latency ran from initiating the HTTP connection through reading the last response byte. All 3,072 offers completed within their trial's scheduled duration. The highest tested rate was 32 pages/s. The PostgreSQL statement timeout was 7 s, the HTTP timeout 9 s. PostgreSQL, HTTP and all load clients shared four vCPUs. Each of two Gunicorn processes had four threads and four native database pool slots.

All configurations used the earlier study's prepared B-trees on `(customer,status,severity) INCLUDE (last_receive_time)` and `(last_receive_time DESC,id)`, alongside fixture indexes. PostgreSQL had 32 MiB shared buffers, 4 MiB work memory and a cluster limit of eight parallel workers. The same physical database was vacuumed and analyzed after seeding, with no write churn during timing. The complete configuration and offered-rate order was reversed for the second visit. These short, warm bursts cover one four-vCPU CPU budget, ten-row pages, a local database and a fixed low-cardinality distribution. Sustained overload, WAN latency, active updates, PgBouncer, other CPU budgets and real operator arrival patterns warrant their own trials. The earlier race fixture covers the benefit of a coherent snapshot under concurrent closures. [Prior race check](https://github.com/steliosx/alerta-fastpath/blob/41e5fb6e1109ac88361d47e9c172af4875eaeeb1/bench/results/2026-12-03-page-scale.md) · [Separate exact-count study](https://github.com/steliosx/alerta-fastpath/blob/41e5fb6e1109ac88361d47e9c172af4875eaeeb1/bench/results/2026-12-03-exact-counts.md)

## Reproduce

From this results revision, verify the saved scope digests, SQL counts, visits and offers and print the complete per-tenant CSV, including median, p95, errors, skipped refreshes, rate after draining and actual PostgreSQL worker counts.

```sh
python3 bench/concurrent_pages/summarize.py bench/results/2026-12-03-concurrent-full-pages.json.gz
```

To rerun the matrix on a disposable Linux x86-64 machine, use CPython 3.12, PostgreSQL 18 server/client tools and headers, `pg_stat_statements` and PgBouncer on PATH. The workload uses native pooled PostgreSQL connections over a private socket and loopback HTTP. The driver runs both orders in the same invocation.

```sh
git switch --detach 6addf78bb20202be632cf3c62498f482e894ae01
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
rig=$(mktemp -d)
bash bench/concurrent_pages/build.sh "$rig" forward
```

The driver pinned product `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` and verified wheel SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. The uncompressed result is 710,985 bytes, SHA-256 `23bacbc612408b4dfdda74135f2780aff3ccd7783b84107b6ebe80395f262470`. One earlier setup rejected a cutoff written with `+00:00` and no fractional seconds. The pilot parser used request time when that format failed to parse. The corrected trial sends the accepted UTC form with fractional seconds and a literal `Z`, checking the distinct resulting populations. [Initial fixture rejection](https://github.com/steliosx/alerta-fastpath/actions/runs/47092805332) · [Measured harness](https://github.com/steliosx/alerta-fastpath/tree/6addf78bb20202be632cf3c62498f482e894ae01/bench/concurrent_pages)
