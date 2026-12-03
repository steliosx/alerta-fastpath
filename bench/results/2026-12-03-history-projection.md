# Faster recent-history pages with the existing PostgreSQL schema

Alerta expands each alert’s history array into events for `GET /alerts/history`. For each event the old query also sent its parent’s entire array to Python, which decoded and discarded it. Selecting the event and its parent metadata once preserves the public response. It removes up to 3.41 MB of PostgreSQL text-protocol fields per 1,000-event request in these fixtures. The HTTP response size is identical.

| Dataset and page | Laptop, PG 18.6, median before → after | Hosted Linux, PG 16.16, median before → after |
| --- | ---: | ---: |
| 1,000 alerts, admin, 10 events | 40.5 → 38.1 ms | 24.0 → 20.2 ms |
| 1,000 alerts, admin, 100 events | 78.9 → 44.8 ms | 66.2 → 30.4 ms |
| 1,000 alerts, admin, 1,000 events | 512.0 → 129.4 ms | 543.5 → 124.1 ms |
| 1,000 alerts, ACME tenant, 1,000 events | 540.8 → 115.5 ms | 601.5 → 112.8 ms |
| 100,000 alerts, admin, 10 events | — | 636.2 → 599.8 ms |
| 100,000 alerts, admin, 1,000 events | — | 1,248.5 → 821.5 ms |
| 100,000 alerts, ACME tenant, 1,000 events | — | 706.4 → 251.2 ms |

On the 1,000-alert dataset, the hosted p95 for 1,000 events moved from 566.6 to 141.2 ms for the administrator and from 615.4 to 122.5 ms for ACME. The laptop p95s moved from 552.0 to 145.1 ms and 595.2 to 137.6 ms. Each p95 has 20 paired samples. The larger dataset has three pairs, so only medians are reported. At 100,000 alerts the broad administrator request still scans and expands histories across the table.

## Reproduce with your own workload

The harness compares main `317457e` with the one-line product change in `8392236`. Both use direct PostgreSQL connections and one synchronous Gunicorn worker per arm. Requests alternate between arms and rotate through two visibility scopes and three page sizes. The harness checks anonymous denial, seed membership, tenant visibility, complete page bytes and ordering before timing, then rechecks the digest of every timed response. Finite timestamps are distinct in the fixture to make ordering verifiable. The endpoint orders equal timestamps without a tie-breaker. Their relative order, including which tied rows land on a page boundary, can differ across plans; the page hashes above cover the distinct-time fixture. PostgreSQL field bytes are calculated from the selected data. Wall time is measured at the HTTP client after reading the complete response.

The two installations returned matching page hashes at 1,000 alerts. Get the [benchmark revision](https://github.com/steliosx/alerta-fastpath/tree/bdeb2a4539d9a606c66010ddc5917ffc2869ffd9), make the two product commits available locally, install the locked dependencies and provide disposable PostgreSQL tools. The command below repeats the smaller dataset.

```sh
.venv/bin/python bench/history_projection_http.py --disposable-local \
  --source-commit 317457e5d530a49e02811e50101fc9eb5123ed30 \
  --candidate-commit 83922364889a91faeff4c02ef523212601ec58d9 \
  --rows 1000 --pairs 20
```

Repeat at the page sizes and event depths seen on the operator desk. Page size, custom Python plugins, WAN latency and concurrent writes can all change the gain. [All samples and page hashes](2026-12-03-history-projection.json) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47029797820)
