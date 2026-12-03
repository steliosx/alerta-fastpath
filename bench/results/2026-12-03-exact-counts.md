# Exact counts for existing Alerta clients

A client that needs the ten most recent alerts and their exact counts can keep calling `/alerts`. In the 100,000-alert fixture, two optional indexes took that request for a 1,000-alert customer from **42.2 to 2.9 ms** on PostgreSQL 18.7 and **52.0 to 2.4 ms** on PostgreSQL 19.0, after 7,692 status and severity changes. These are medians from the same Fastpath control with and without indexes. They apply to this customer distribution and receipt-time sort.

For a broader tenant, a separate application option helps PostgreSQL use multiple workers for the count. Enable it selectively. The index layout mattered more to the mixed desk workload, and grouping first made high-cardinality custom labels slower.

## What the installed API returned

Two clean wheels, control `35767df59ecd38c1d57f2e48ee55a97773fe0cc8` and candidate `9af5840cabbfdde512c22877b321102f786d990c`, served 4,480 timed authenticated HTTP requests on the two servers. Each server used four index layouts, two visibility states, both wheel variants, seven authorization/filter cases and two passes in opposite orders. Every full-list and count response matched across variants within each state, including severity and status distributions, ordered IDs, customers and pagination. The empty page's request-time timestamp was checked for presence and excluded from the digest. Separate SQL grouped each field and checked membership. Scope covered the administrator, single and joint customers, filtered desks and an empty customer.

| Receipt-time workload after 7,692 changes | PG 18.7 median | PG 19.0 median |
| --- | ---: | ---: |
| 60% tenant, exact count, original → paired SQL, no optional indexes | 31.5 → 18.9 ms | 34.9 → 20.5 ms |
| 60% tenant, full list, original → paired SQL, no optional indexes | 57.4 → 44.6 ms | 61.5 → 45.5 ms |
| 1% tenant, full list, original SQL, original layout → count-cover index alone | 42.2 → 4.1 ms | 52.0 → 3.0 ms |
| 1% tenant, full list, original SQL, original layout → both indexes | 42.2 → 2.9 ms | 52.0 → 2.4 ms |
| Administrator, exact count, original SQL, original layout → both indexes | 33.1 → 48.7 ms | 35.7 → 38.0 ms |

The layouts added a B-tree on `(customer, status, severity) INCLUDE (last_receive_time)` (4.59 MiB) and/or `(last_receive_time DESC, id)` (6.45 MiB). Recent changes left 4,598 of 9,091 heap pages all-visible. On the 60% tenant the indexed original count went from zero heap fetches immediately after vacuum to 54,666 on PG 18 and 50,057 on PG 19. The update batch after a checkpoint wrote about 55.4 MB WAL on the original layout, 56.5 MB with the count index and 63.4 MB with both. Those measurements include full-page images. Measure the site's own updating and replication costs before selecting a layout.

## When parallel counts help

With `FASTPATH_PAIRED_COUNTS = True`, the ordinary PostgreSQL backend groups the visible alerts by (severity, status). PostgreSQL then sums the inner counts into the same two distributions. On the unindexed 60% tenant, the plans used two workers to produce partial counts. The application still receives one row per marginal bucket. The existing custom-backend fallback and bound scope/filter arguments continue to apply.

An import with 36,035 combinations across 100,000 rows returned the same 380 buckets in both variants, including SQL NULLs. The administrator's median database-method time grew from 31.2 to 38.5 ms on PG 18 and from 24.5 to 29.9 ms on PG 19. Nullable imported values were checked at the database-method boundary. The legacy HTTP JSON provider has a separate limitation when null and ordinary labels coexist. Use the SQL method's timings only for that import.

## Foreground traffic and senders

A second run on PostgreSQL 16.16 held the installed wheel constant and toggled the option. Two Gunicorn processes shared four CPUs with PostgreSQL. Each had four HTTP threads and four native database slots. The eight independent lanes offered two different tenants' legacy lists, one alert detail, one ACK plus immediate readback, and four duplicate senders. Each arm lasted 24 seconds. The driver verified 49,149 duplicate receipts and 12,287 saved acknowledgements. Across all arms it recorded 98,304 scheduled tasks, 92,004 completions and 6,300 missed slots. A missed slot represents offered work a busy client could not start.

| At 160 scheduled operations per second | East list p95 | West list p95 | Confirmed ACK p95 | Missed slots per 3,840 offers |
| --- | ---: | ---: | ---: | ---: |
| Original layout, original counts, parallel workers allowed | 191–203 ms | 177–182 ms | 41–42 ms | 602–606 |
| Original layout, paired counts, parallel workers allowed | 169–172 ms | 202–203 ms | 44 ms | 600–602 |
| Both indexes, original counts, parallel workers allowed | 27 ms | 18 ms | 17 ms | 0 |
| Both indexes, paired counts, parallel workers allowed | 23 ms | 17 ms | 16 ms | 0 |

Disabling parallel query for the unindexed original arm cut confirmed ACK p95 to 18–19 ms but still missed 599–604 offers. The operator and four senders compete for CPU with parallel scans. With both indexes, the monitor sampled no active parallel worker, and at 96 operations/s every indexed arm completed its offers. This was one host with controlled parallelism and short repeated phases. A broad dashboard read and a mixed desk can favor different settings.

## Reproduce

Use the standard-library auditor to print all matched HTTP medians and mixed outcomes from the checked-in gzip files.

```sh
python3 bench/audit_exact_counts.py bench/results/2026-12-03-exact-counts-*.json.gz
```

The PostgreSQL 18/19 harness builds both exact wheels from Git, seeds an isolated database and exposes seven work scopes on loopback. The fixed-demand harness uses a fresh disposable database for each configuration. Repeat with your own customer skew, label cardinality, vacuum state, available CPU and current index definitions. [PG 18/19 harness](https://github.com/steliosx/alerta-fastpath/blob/2d2e4230382dc5bc1e4bf956f75fccd190aff49c/bench/legacy_desk_counts.py) · [PG 18/19 run](https://github.com/steliosx/alerta-fastpath/actions/runs/47063473193) · [Mixed harness](https://github.com/steliosx/alerta-fastpath/blob/5b2517eb9fd27dc7b1d2602220eb97e86ec83694/bench/stock_shift/live_counts.py) · [Mixed run](https://github.com/steliosx/alerta-fastpath/actions/runs/47063097550)
