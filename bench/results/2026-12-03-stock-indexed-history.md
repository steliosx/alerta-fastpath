# Stock Alerta and Fastpath recent-history response times

On a fixture with 100,000 alerts, a customer opening the most recent 1,000 events waited 493 ms on stock Alerta 9.1.0 and 35 ms on indexed Fastpath. An administrator opening the same size page across customers waited 996 ms and 35 ms respectively. Each timing spans the authenticated HTTP request through the last response byte.

| Alerts | Caller | Page size | Median ms, stock → Fastpath | Median speedup | p95 ms, stock → Fastpath |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | Administrator | 10 | 21.40 → 7.14 | 3.00× | 21.78 → 7.70 |
| 1,000 | Administrator | 100 | 48.29 → 10.38 | 4.65× | 48.98 → 11.08 |
| 1,000 | Administrator | 1,000 | 347.02 → 33.81 | 10.26× | 369.53 → 49.40 |
| 1,000 | Customer | 10 | 11.19 → 7.10 | 1.58× | 11.67 → 7.75 |
| 1,000 | Customer | 100 | 38.05 → 9.59 | 3.97× | 39.23 → 10.44 |
| 1,000 | Customer | 1,000 | 391.99 → 33.92 | 11.56× | 400.36 → 50.00 |
| 100,000 | Administrator | 10 | 564.95 → 7.43 | 76.00× | 568.10 → 8.11 |
| 100,000 | Administrator | 100 | 601.32 → 10.50 | 57.28× | 603.52 → 11.30 |
| 100,000 | Administrator | 1,000 | 996.21 → 34.83 | 28.60× | 1015.03 → 50.81 |
| 100,000 | Customer | 10 | 101.88 → 7.37 | 13.83× | 103.21 → 7.77 |
| 100,000 | Customer | 100 | 133.53 → 9.63 | 13.87× | 135.78 → 10.30 |
| 100,000 | Customer | 1,000 | 492.56 → 34.90 | 14.11× | 515.45 → 52.50 |

The trial ran on a standard GitHub-hosted Linux runner with PostgreSQL 16.16. Both applications served the same warmed synthetic database. Twenty alternating pairs per case give 480 timed HTTP responses across both fixture sizes. The stock worker used revision `ed6795f5515b4aee264535214e05400fa332f0e1`. Fastpath used the installed wheel built from `21c26f9665731780cc29b8c2ee03f71fcc96f6bc`, with the optional recent-history indexes and feature flag. The results include the smaller projection, datetime formatting and indexed search together. The raw reports label stock as `shipped` and Fastpath as `projected`.

The harness verified response bytes for each timed page, rare and empty customer scopes, a selective filter, a deep page and startup before index installation. On a separate fixture, equal-time events followed the documented Fastpath tie order. Stock permits a different order within ties. Twenty samples per arm support the reported descriptive p95. Collect more samples for a deployment p99.

For a small tenant, the indexes alone can slow a large page compared with the optimized flat Fastpath query. The indexes also consume space and increase WAL. Measure the foreground read/write mix and standby replay when deciding whether to enable them. [Same-wheel comparison](2026-12-03-indexed-product.md) · [Installation and rollback](../../docs/indexed-history-deployment.md)

[1,000-alert raw report](2026-12-03-stock-indexed-history-1000.json) · [100,000-alert raw report](2026-12-03-stock-indexed-history-100000.json) · [Hosted run and exact harness](https://github.com/steliosx/alerta-fastpath/actions/runs/47040450638)
