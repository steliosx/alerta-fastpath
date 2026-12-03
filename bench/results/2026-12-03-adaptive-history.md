# Reducing database work on broad recent-history pages

At 100,000 synthetic alerts, the administrator’s most recent 1,000 events took a median 1,136 ms with the flat PostgreSQL query. Restricting the candidate parents with two expression indexes and an adaptive cutoff took 11.81 ms. For one specific resource, the flat query took 2.36 ms and the adaptive version took 4.80 ms. The size and selectivity of the working set matter.

| Source and population | Query | Flat ordered reference | PR #13 parent limit | Adaptive cutoff |
| --- | --- | ---: | ---: | ---: |
| Hosted PG 16.16, 100k | Admin, 10 events | 621.66 ms | 0.50 ms | 0.71 ms |
| Hosted PG 16.16, 100k | Admin, 1,000 events | 1,135.96 ms | 24.86 ms | 11.81 ms |
| Hosted PG 16.16, 100k | ACME, 1,000 events | 143.82 ms | 25.37 ms | 9.53 ms |
| Hosted PG 16.16, 100k | One resource, 1,000-event limit | 2.36 ms | 2.33 ms | 4.80 ms |
| Laptop PG 18.6, 1k | Admin, 1,000 events | 29.00 ms | 27.18 ms | 12.03 ms |
| Laptop PG 18.6, 1k | ACME, 1,000 events | 3.82 ms | 5.30 ms | 10.52 ms |

These are four warm PostgreSQL execution samples per case. The reference gives equal-time rows a defined order using parent ID and array position. The existing HTTP API orders by event time alone. The query experiment checks full rows and ordinal order before and after 375 mutations in 20 regular cases. The new candidate also passed 50 cases involving NULL timestamps, real infinities, deep ties, repeated IDs, unusual array bounds and tenant visibility. The HTTP comparison is a separate experiment.

At 100k, the two candidate indexes added 18,251,776 bytes. The 375 commits generated 905,856 bytes of WAL with those indexes and 765,784 bytes on the flat reference (+18.3%). At 1k the corresponding WAL increase was 29.0%. Full-page writes and autovacuum were disabled for these warm write measurements. A production decision needs the site's HTTP read mix, commit latency and replica budget. The narrow-resource and small-tenant results favor retaining access to the flat query.

The downloadable JSON files contain individual samples, buffer use, index sizes, per-commit WAL and full first plans. Decompress with `gzip -dc`. [100k hosted evidence](2026-12-03-history-adaptive-hosted-100k.json.gz) · [1k laptop evidence](2026-12-03-history-adaptive-laptop-1k.json.gz) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47033329703) · [Query and reproduction instructions](../adaptive-history.md)
