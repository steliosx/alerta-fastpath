# Authenticated HTTP history on the shared laptop

With 100,000 synthetic alerts, an admin fetching the latest 1,000 events received the same 441,969-byte response in a median of 94 ms with the adaptive query, down from 788 ms with the flat query. A tenant fetching 1,000 events received the same 443,716-byte response in 91 ms, down from 201 ms. At 1,000 alerts the tenant’s 1,000-event page went from 59 ms to 71 ms. Leaving the flat query available is worthwhile for smaller installations and selective reads. The separate SQL trial also found a regression for an exact-resource filter. [Query, index and write-cost measurements](2026-12-03-adaptive-history.md)

| Caller | Page size | 1k alerts, flat → adaptive median ms | 100k alerts, flat → adaptive median ms | 100k speedup |
| --- | ---: | ---: | ---: | ---: |
| Admin | 10 | 41.48 → 36.41 | 598.38 → 35.91 | 16.66× |
| Admin | 100 | 41.85 → 43.81 | 647.64 → 41.06 | 15.77× |
| Admin | 1,000 | 73.34 → 72.71 | 788.12 → 94.28 | 8.36× |
| Tenant | 10 | 32.05 → 32.80 | 146.96 → 28.61 | 5.14× |
| Tenant | 100 | 33.23 → 39.78 | 171.81 → 39.75 | 4.32× |
| Tenant | 1,000 | 58.84 → 70.98 | 201.00 → 91.48 | 2.20× |

Both arms used Fastpath `5e6c99290b54c6cfe1d78c49a392026fd789bf09`, the production app factory, one synchronous Gunicorn worker each and direct connections to the same private PostgreSQL 18.6 database. The benchmark revision was `39c7db5155bfe54949429cd74984d52dbc0a25b4`. The measured difference was the history query in a disposable application export. At 100k the planner chose the global parent-peak index and the alert primary key in both roles. The flat query used neither optional parent index. Different event depth, date distributions, tenant selectivity and site statistics may change the choice. [Benchmark method and commands](../adaptive-history.md)

All six combinations passed anonymous denial, expected result membership and complete response-byte checks. Every timed sample matched the expected digest. In a separate equal-time fixture the flat and adaptive queries returned different valid orders on three of four small pages at 1k and four of four at 100k. The adaptive pages consistently matched the timestamp, parent ID and array position rule. Clients depending on incidental tie order could see different records at a page boundary.

These are warm-cache, one-client loopback reads on a shared laptop running CPython 3.12.16. Cases rotated and arm order alternated. Timings include the final HTTP response byte. At 1k there were three pairs per case and at 100k six. Concurrent host activity limits timing precision. Tail latency, production concurrency, cross-site behavior, steady-state write throughput and total shift performance require separate measurements. The raw results include every sample, response byte count and digest, untimed tie verdicts and estimated plans. [1k raw JSON, gzip](2026-12-03-history-adaptive-http-laptop-1k.json.gz) · [100k raw JSON, gzip](2026-12-03-history-adaptive-http-laptop-100k.json.gz)

## Independent hosted repetition at 100,000 alerts

PostgreSQL 16.16 on a GitHub-hosted runner reproduced the large-table gains across all six authenticated requests. The trial alternated the query order across six pairs per case. The two arms returned identical response bytes in the measured workload. A separate tie fixture reproduced the same documented ordering difference on all four small pages. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47035292568) · [Raw JSON, gzip](2026-12-03-history-adaptive-http-hosted-100k.json.gz)

| Caller | Events | Flat median (ms) | Adaptive median (ms) | Speedup |
| --- | ---: | ---: | ---: | ---: |
| Admin | 10 | 444.67 | 8.06 | 55.16× |
| Admin | 100 | 456.84 | 11.56 | 39.51× |
| Admin | 1000 | 552.67 | 40.18 | 13.75× |
| Tenant | 10 | 86.58 | 8.09 | 10.70× |
| Tenant | 100 | 92.30 | 10.57 | 8.73× |
| Tenant | 1000 | 126.29 | 39.82 | 3.17× |
