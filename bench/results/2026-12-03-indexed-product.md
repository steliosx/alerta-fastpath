# Indexed recent history through an installed Fastpath build

The opt-in query serves broad recent-history requests for administrators and individual customers. The default flat query continues to handle selective filters, multiple customers and page offsets that would require considering more than 1,000 events. Both workers in each trial used the same wheel. One worker enabled the optional indexes. A third startup checked that setting the flag before installing the migration still serves HTTP through the flat query.

| Caller | Events | 1k alerts, flat → indexed median ms | 100k alerts, flat → indexed median ms | 100k speedup |
| --- | ---: | ---: | ---: | ---: |
| Administrator | 10 | 18.80 → 9.04 | 446.48 → 8.88 | 50.26× |
| Administrator | 100 | 19.59 → 12.55 | 454.40 → 12.41 | 36.61× |
| Administrator | 1,000 | 41.67 → 38.99 | 555.51 → 40.06 | 13.87× |
| Customer | 10 | 9.20 → 9.16 | 88.13 → 9.02 | 9.77× |
| Customer | 100 | 11.71 → 12.07 | 93.83 → 11.84 | 7.92× |
| Customer | 1,000 | 33.75 → 39.79 | 127.50 → 39.89 | 3.20× |

The comparison ran on standard hosted Linux with PostgreSQL 16.16, six alternating pairs per case, one synchronous Gunicorn worker per configuration and a warmed shared database. Timings cover authentication through receipt of the last HTTP response byte. Both arms returned byte-identical measured pages. A separate equal-time fixture exercised the legal change in order at page boundaries. The opted-in order is descending event time, parent ID and array position. Smaller installations can lose latency on large tenant pages. Use the measured table size and workload as a starting point for choosing the option.

The trial checked a rare tenant with ten returned entries, an empty tenant, anonymous access, a selective resource filter and a deep page. A separate set of untimed requests recorded which SQL statements PostgreSQL actually executed. Global and single-customer broad reads selected the indexed query. The selective and deep requests used the flat query. The package revision, individual durations, response digests and per-run wheel SHA-256 are in the raw reports. [1k samples](2026-12-03-indexed-wheel-1000.json) · [100k samples](2026-12-03-indexed-wheel-100000.json) · [Hosted qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47039712765)

The migration adds two indexes. On the earlier 100k fixture they occupied 18.25 MB and increased WAL across its mutations by 18.3%. Check available storage, write volume and standby lag on the intended deployment. The separate PostgreSQL 18.7 drill canceled an index build while a writer held it, resumed with the correct existing objects, verified standby replay and promoted the fenced standby. [Index cost measurements](https://github.com/steliosx/alerta-fastpath/pull/20) · [Deployment and rollback](../../docs/indexed-history-deployment.md) · [Migration drill](https://github.com/steliosx/alerta-fastpath/actions/runs/47039761117)

For the end-to-end comparison with the original Python application, see the [stock Alerta 9.1.0 measurements](2026-12-03-stock-indexed-history.md).
