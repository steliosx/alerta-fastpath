# Does transaction PgBouncer preserve Alerta's open-queue index?

**Yes for stock Python Alerta 9.1.0 in this test.** With 235 open alerts among 100,135, a busy customer's authenticated first page fell from **122.86 to 4.64 ms** median through transaction PgBouncer after adding the partial index. Direct to PostgreSQL, the same request fell from **129.35 to 6.92 ms**. PostgreSQL saw a literal open status on both routes and used the index for each of the page's three underlying queries. A custom dashboard that binds status in a reusable server-prepared statement can behave differently. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47077867159) · [Raw timings, actual plans and controls](2026-12-03-stock-prepared-open.json.gz) · [Run the comparison](../stock_prepared_open/README.md)

## Authenticated stock HTTP

Each cell gives p50 in milliseconds without the extra index → with it, from 20 warm HTTP responses per layout. The API process and the requester were the same in both transport arms. The only schema change was `CREATE INDEX lab_open_customer ON alerts(customer) WHERE status='open'`.

| Open population | Request | Direct PostgreSQL | Transaction PgBouncer |
|---|---|---:|---:|
| 235 (0.235%) | East customer, open page | 129.35 → 6.92 | 122.86 → 4.64 |
| 235 | East customer, standalone open count | 83.48 → 4.19 | 75.63 → 2.28 |
| 235 | Global administrator, open page | 126.72 → 7.21 | 120.25 → 4.97 |
| 235 | Customer with zero matching alerts, open page | 126.30 → 5.12 | 118.72 → 3.01 |
| 235 | East customer, closed page | 130.81 → 130.90 | 123.59 → 124.51 |
| 25,134 (25.10%) | East customer, open page | 128.06 → 41.98 | 119.05 → 34.32 |
| 25,134 | East customer, standalone open count | 86.56 → 16.61 | 76.79 → 10.80 |
| 25,134 | Global administrator, open page | 125.79 → 125.06 | 117.37 → 117.59 |
| 25,134 | Customer with zero matching alerts, open page | 128.45 → 6.01 | 120.03 → 3.48 |
| 25,134 | East customer, closed page | 123.70 → 122.56 | 117.58 → 117.84 |

The sparse east open-page p95 fell from 134.71 to 7.10 ms direct and 131.24 to 5.10 ms pooled. At 25% open, east's pooled p95 went from 124.99 to 38.45 ms. The 25%-open global administrator's three queries all bypassed the partial index on both routes. The same index was used for the busy and empty customer scopes. The closed page bypassed it in every arm.

Each page included the ordered alert rows plus severity and status histograms. Their complete authenticated JSON matched across layouts, routes and visits after normalizing the empty page's request-time marker. The standalone count retained its normal treatment of future and NULL receipt times. In the quarter-open population, east's list counted 17,422 and its standalone count counted 17,491. Anonymous list and count requests were rejected. The stock app used one Gunicorn worker, two threads and one requesting client. PgBouncer used two server slots in transaction mode. Its counters increased by 833 queries per HTTP visit. These timings describe low concurrency on one host.

## When a prepared dashboard loses the benefit

A separate Psycopg 3.2.13 client used protocol-level named preparation for the exact east-customer sorted page and standalone severity histogram captured from the upstream server. The authorization scope remained a bound customer array in every case. We changed whether the status value was also bound. PostgreSQL confirmed `from_sql=false` for the live statements, and the two-backend reassignment control returned the same scoped IDs through PgBouncer.

| Sparse east open query through transaction PgBouncer | Page median, ms | Severity histogram median, ms | Open index for page |
|---|---:|---:|---|
| Bound status, forced custom plan | 1.20 | 0.26 | Used |
| Bound status, forced generic plan | 26.95 | 24.93 | Bypassed |
| Fixed open status, forced generic plan | 0.91 | 0.18 | Used |
| Bound status, automatic, first eight calls requested open | 1.14 | 0.30 | Used |
| Bound status, automatic, first eight calls requested closed | 26.33 | 0.31 | Bypassed |

The forced generic open page with a bound status touched 22,252 PostgreSQL shared blocks in its recorded execution (16,031 hits and 6,221 reads). The custom bound-status page and generic fixed-open page each touched 79, all hits. These are PostgreSQL buffer counts; a read into shared buffers can be satisfied by the OS cache. Each reported SQL median uses six post-warmup observations of the matching east/open inputs. SQL timing covers query execution through client retrieval. The other HTTP queries, authentication and JSON response formatting are part of the HTTP timings above.

The automatic planner's history mattered. After eight initial closed-page calls on the sparse population, the same backend had executed five custom and three generic plans. Later open calls continued with the generic page. After eight initial open calls it had executed eight custom plans, and the later open page continued to use the index. The separate severity count stayed custom under both histories. On the quarter-open population, both histories kept the tested page custom. The direct and pooled diagnostic sessions exhibited the same choices. A separate pooled client held the original server connection open during the reassignment check, which forced the first client onto a second physical backend in both populations.

A dedicated open-only dashboard statement can keep the application's fixed status predicate while binding every user-controlled value, including the tenant. For a dashboard that switches status interactively, first test automatic planning with that desk's usual order of open and closed requests. A generic plan must also return closed results and cannot rely on an index containing open rows only. The planner may also choose a scan when the status is known but matches a large share of the table. [PostgreSQL partial-index eligibility](https://www.postgresql.org/docs/18/indexes-partial.html) · [PostgreSQL custom and generic plans](https://www.postgresql.org/docs/18/sql-prepare.html)

## Evidence and limits

The hosted job used PostgreSQL 18.7, PgBouncer 1.26.1, Python 3.12.16 and the checksum-verified upstream Alerta 9.1.0 wheel with psycopg2 2.9.11. The separate diagnostic client used libpq 19.0 and `max_prepared_statements=100`. The experiment made 1,280 measured HTTP requests across two independently prepared data distributions, plus warmups and separate plan captures. The run completed at fixture revision `c191d1a530d9a3bbaa57ebed7bd99d7788b637f1`. The uncompressed raw JSON is 410,256 bytes with SHA-256 `5f1a5746bcc9459cd2afc6df123b2f701100af6c0c1be6630142531a3d78f1cf`. [Reproduction, local SQL checklist and summary command](../stock_prepared_open/README.md)

The partial index occupied 16 KiB or 192 KiB depending on open population. This test measured reads after identical recent updates. In the previous matched write trial, crossing the open/closed boundary raised whole-cluster WAL from approximately 14.48 to 19.41 MB for 1,204 transitions and reduced HOT updates from 745 to zero. Measure that cost at your own transition rate, especially for an asynchronous second site. [Upstream write and HOT measurements](2026-12-03-upstream-open-customer.md#storage-and-writes)
