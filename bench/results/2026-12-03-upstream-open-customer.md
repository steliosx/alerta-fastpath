# Open-queue performance on upstream Python Alerta 9.1.0

**Upstream Alerta users can get a large improvement on sparse open queues with a single customer index, without changing Python.** With 235 open alerts among 100,135, the global admin’s median full HTTP response fell from 122.30 to 7.22 ms. With 25,134 open, the same admin request stayed around 121 ms. A single busy customer still improved from 124.53 to 38.91 ms at that higher open fraction. [Hosted job](https://github.com/steliosx/alerta-fastpath/actions/runs/47071519371) · [Raw HTTP and write evidence](2026-12-03-upstream-open-customer.json.gz)

## Which desks benefited

Each cell gives baseline → indexed full HTTP latency in milliseconds. The two fractions were prepared independently; compare layouts within each population. Existing full lists and count responses were preserved at uniquely ordered positions.

| Authenticated request | 235 open (0.235%), p50 | 25,134 open (25.10%), p50 |
|---|---:|---:|
| Admin, open, first ten | 122.30 → 7.22 | 120.49 → 121.63 |
| Busy customer east, open, first ten | 127.66 → 6.83 | 124.53 → 38.91 |
| Joint east/west, open, first ten | 101.10 → 7.01 | 107.93 → 57.33 |
| Quiet customer, open, first ten | 121.62 → 4.96 | 125.10 → 8.36 |
| East, open, page two of 50 with raw data and history | 130.13 → 10.27 | 136.12 → 51.49 |
| Admin, unfiltered, first ten | 115.85 → 117.56 | 113.78 → 115.08 |
| East, unfiltered, first ten | 112.30 → 114.97 | 109.20 → 110.51 |
| Admin, separate open count | 52.91 → 5.04 | 56.91 → 57.41 |
| East, separate open count | 79.13 → 4.49 | 86.15 → 15.43 |
| Joint, separate open count | 78.21 → 4.42 | 71.58 → 68.91 |

There were 71 and 17,491 open east alerts in the two populations. The quiet tenant had zero and 227. Only the empty-case response's request-time field was normalized for comparisons. The rank and timestamp remained correct in all tie fixtures, but full JSON digests varied on all-equal pages in the sparse population and on a boundary tie in the higher-open population, including between unindexed visits. Clients that need reproducible IDs on those ties would need an agreed additional sort key. The unfiltered control gained little because it includes closed rows too.

The empirical p95 for the sparse admin page was 137.93 → 7.72 ms. At the higher open fraction, admin p95 was 132.16 → 127.10 ms and east p95 was 129.16 → 42.35 ms. With 16 samples per layout, this nearest-rank p95 is the slowest observed sample. It measures a small controlled run. More repeats under the operator's normal concurrency are needed for a service-level target.

## Storage and writes

The index occupied 16 KiB for 235 open rows and 192 KiB for 25,134. A separate checkpoint preceded each 1,204-row write block. The table gives mean whole-cluster WAL across the two layout visits, in decimal MB; both visits returned all 1,204 IDs.

| Per 1,204 changed alerts | Sparse, baseline → indexed | 25% open, baseline → indexed |
|---|---:|---:|
| Receipt-time/severity updates, WAL | 13.693 → 13.695 MB | 13.691 → 13.731 MB |
| Receipt-time/severity updates, heap-only | 742 → 742 | 742 → 742 |
| Open/closed membership flips, WAL | 14.476 → 19.411 MB | 14.474 → 19.558 MB |
| Membership flips, heap-only | 745 → 0 | 745 → 0 |

The ~34–35% extra WAL came from blocks that changed status. It should enter a dual-site capacity estimate at the site's actual transition rate. Full-page images after checkpoints and this seeded heap contribute to these measurements. This experiment did not measure replica lag.

## What ran

The server was the [official PyPI Alerta Server 9.1.0 release](https://pypi.org/project/alerta-server/9.1.0/#files). The runner verified the 169,103-byte wheel against SHA-256 `50e3d49655e14a2361341871901b9a23a8a99658c1c93316a636f8585ab3e2df`, installed it into its own locked Python 3.12 environment, and started its normal Gunicorn app factory. The installed app, schema, HTTP routes, PostgreSQL backend and formatting modules matched the seven recorded historical import files at `ed6795f5515b4aee264535214e05400fa332f0e1`. The Fastpath package was absent. Earlier urgency results labeled “shipped” and “stock” used Fastpath at `35767df` and are reported [separately](2026-12-03-urgency-sort.md).

We served identical authenticated requests from customers east and west, a low-volume customer, an empty scope and an administrator with global visibility. Each 100,135-row population used the same alert data, custom severity aliases, imported labels, full alert history and role grants in both index layouts. A fresh Gunicorn worker and a fresh physical clone served each layout. Each clone received 7,692 duplicate-count row updates after the index-build step. The order was baseline/index/index/baseline. Each measured cell has 16 warm observations after two discarded warm-ups per visit.

The timed list used `GET /alerts?sort-by=severity&sort-by=lastReceiveTime&status=open`. We compared ordered IDs, exact scoped severity/status counts and hashes of the complete JSON. The second-page request used 50 rows with history and raw data. The independent count request used `GET /alerts/count?status=open`. The list applies a default query-time ceiling. The separate count oracle includes future and NULL timestamps whenever that endpoint includes them. All negative scope and anonymous-access cases were checked. Ordinary unique sort positions had to match across all visits. On ties the oracle verifies both public sort keys at every returned position and tenant eligibility. The public order provides no ID tiebreaker.

## Try it on a representative database copy

First count the actual open population for the busy customer, the quiet customer and the whole site, including during a sustained incident. Capture the HTTP latency distribution for a real authenticated list and a separate count. Keep the same client permissions, sort parameters, raw/history flags, request order and representative recent writes on both layouts.

```sql
SELECT customer, count(*) AS all_alerts,
       count(*) FILTER (WHERE status = 'open') AS open_alerts
FROM alerts
GROUP BY customer
ORDER BY open_alerts DESC;
```

The sole experimental schema difference was the following index. Its predicate must match the statuses operators actually request. Change-control and index-build choices belong to the site's DBA.

```sql
CREATE INDEX lab_open_customer ON alerts (customer) WHERE status = 'open';
```

Compare open-only pages, unfiltered pages and write costs separately. A status-changing statement can incur index maintenance and lose a heap-only update. A timestamp-only receipt can behave differently. Keep site hooks, writer/reader routing, pool settings, PostgreSQL locale and replication topology intact when repeating the comparison. The hosted test covered one warm database, one worker and serial requests. Its writes were controlled SQL, and it did not time actual plugin execution, replication acknowledgements or WAN transport.

To reproduce the fixture, check out harness commit `f0b97d9`, set `FASTPATH_PG_BINDIR` to PostgreSQL 18's binary directory on a disposable machine with Python 3.12, and run `bash bench/urgency_sort/run_upstream.sh /tmp/upstream.json`. The later evidence commit includes `python bench/urgency_sort/summarize_upstream.py /tmp/upstream.json`. The raw report records all HTTP samples, index sizes, write counters, dependency versions and verified module digests.
