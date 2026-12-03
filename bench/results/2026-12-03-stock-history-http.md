# Recent history against stock Alerta

On a standard GitHub-hosted Linux runner, the tenant-scoped 1,000-event page took **382.9 ms on stock Alerta and 28.5 ms on Fastpath**, a 13.4× median speedup at 1,000 alerts. At 100,000 alerts, the same tenant page went from 496.5 to 130.6 ms (3.8×). The administrator’s broad query showed smaller gains. No schema change was needed.

| Alert population | Reader and page | Stock median | Fastpath median | Speedup |
| ---: | --- | ---: | ---: | ---: |
| 1,000 | Admin, 10 events | 21.4 ms | 18.4 ms | 1.16× |
| 1,000 | Admin, 100 events | 47.9 ms | 20.9 ms | 2.29× |
| 1,000 | Admin, 1,000 events | 343.1 ms | 40.8 ms | 8.40× |
| 1,000 | ACME, 1,000 events | 382.9 ms | 28.5 ms | 13.42× |
| 100,000 | Admin, 10 events | 568.1 ms | 543.2 ms | 1.05× |
| 100,000 | Admin, 1,000 events | 994.8 ms | 652.9 ms | 1.52× |
| 100,000 | ACME, 1,000 events | 496.5 ms | 130.6 ms | 3.80× |

The same job isolated the two Fastpath changes. With the unused PostgreSQL array already removed, formatting ordinary datetimes before checking for optional BSON reduced a 1,000-event tenant page from 61.6 to 28.5 ms, and an administrator page from 73.8 to 40.2 ms. The 1,000-alert trial had 20 paired samples per scope and page size. For the tenant’s 1,000-event page, p95 was 398.5 ms on stock and 29.4 ms on Fastpath. The larger dataset had six pairs per scenario.

The comparison used stock Alerta 9.1.0 as imported at `ed6795f`, the SQL-only change at `8392236`, and the combined candidate at `5e6c992`. It used the real application factories, authenticated uncompressed loopback HTTP, direct PostgreSQL 16.16 connections and one synchronous Gunicorn worker per arm. There was no Python BSON package or simultaneous intake in these trials. Every timed response had to match the verified complete body. Recheck representative event depths, page sizes and customer visibility in your installation. [Hosted job](https://github.com/steliosx/alerta-fastpath/actions/runs/47032684790) · [Raw samples and hashes](2026-12-03-history-format-hosted.json) · [Python CPU breakdown](2026-12-03-history-cpu.md)

## Laptop replication

Twenty alternating pairs on PostgreSQL 18.6 returned identical response bodies at each scope and page size. This laptop was also running a low-rate operator shift and functional HA tests. The ACME 1,000-entry page improved 9.62× and the administrator’s improved 7.60×. The small pages had much less work to remove. The two machines had different database versions, CPUs and background loads.

| 1,000-alert population | Stock median | Fastpath median | Stock p95 | Fastpath p95 |
| --- | ---: | ---: | ---: | ---: |
| ACME, 10 entries | 31.6 ms | 26.4 ms | 37.7 ms | 38.6 ms |
| ACME, 100 entries | 72.6 ms | 31.7 ms | 125.2 ms | 36.6 ms |
| ACME, 1,000 entries | 552.0 ms | 57.4 ms | 695.1 ms | 89.6 ms |
| Admin, 10 entries | 41.7 ms | 39.8 ms | 65.2 ms | 54.9 ms |
| Admin, 100 entries | 81.6 ms | 42.8 ms | 93.9 ms | 64.7 ms |
| Admin, 1,000 entries | 527.7 ms | 69.4 ms | 656.1 ms | 87.6 ms |

Both trials used direct database connections and the same stock and candidate sources. The laptop used anonymous and cross-customer controls before timing. [Laptop samples, exact revisions and body hashes](2026-12-03-history-format-laptop.json)
