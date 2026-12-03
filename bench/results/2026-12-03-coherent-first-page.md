# Reading one consistent first alert page

An operator can see an alert alongside an exact total of zero when another connection opens that alert between Alerta's count and list reads. An opt-in Fastpath query returns the ordinary first page and its counts from one PostgreSQL statement. On a 50 ms application-to-database link with matching indexes it saved about one round trip on broad, quiet and empty desks. On a local, unindexed broad desk the same query took longer. The switch defaults to off. [Application revision](https://github.com/steliosx/alerta-fastpath/commit/995739cf79ef7fc148889c4601f63e59f647cdb8) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47076370100)

## What an operator sees during a write

A separate SQL connection updated one synthetic alert immediately after PostgreSQL returned the marked request's first statement. The driver held the actual authenticated HTTP request at that boundary and released it after commit. Both directions used the same site, permissions, resource and status filter. Every subsequent fresh request observed the committed change.

| Change during the request | Ordinary full page | Combined full page |
| --- | --- | --- |
| Open alert closes | Zero rows, total 0, status distribution still counts 1 | One open row, total 1, distribution counts 1 |
| Closed alert opens | One open row, total 0, empty distribution | Zero rows, total 0, empty distribution |

Each response in the combined column reflects the state when its statement began. A later browser request still takes a new snapshot. Page two and subsequent requests keep the ordinary paging behavior.

## HTTP latency by geography and desk size

Median times in milliseconds are for the first ten full alerts, ordered by most recent receipt, from a 100,000-row database. The broad tenant owned 60% of the rows, the quiet tenant 1%, and a third tenant had zero matches. Each cell compares the ordinary two reads with the combined statement, using eight warm observations per arm split across opposite execution orders. The WAN adds delay between the WSGI process and PostgreSQL. The end user and WSGI process shared a host.

| Additional indexes | DB round trip | Broad desk | Quiet desk | Empty desk |
| --- | ---: | ---: | ---: | ---: |
| None | Local | 83.05 → 112.90 | 61.90 → 63.51 | 57.44 → 31.09 |
| None | 50 ms | 388.78 → 367.73 | 367.54 → 317.42 | 363.57 → 285.64 |
| Tenant count and receipt order | Local | 19.35 → 19.64 | 4.01 → 4.17 | 2.98 → 3.18 |
| Tenant count and receipt order | 50 ms | 326.87 → 276.26 | 310.46 → 259.35 | 309.04 → 258.27 |

Pages of 100 had similar geographic behavior. The local broad unindexed page went from 85.33 to 118.31 ms, and the indexed WAN page went from 328.58 to 277.55 ms. Moving the application close to the writer gave a larger saving here than changing this one query. Increasing the number of connections would leave the per-request round trips in place.

## Try it on a disposable copy

Set `FASTPATH_CONSISTENT_FIRST_PAGE = True` in the Python site configuration for one group of workers. Keep the same credentials, tenant sizes, query parameters, indexes, statement timeout and worker budget for both measurements. Exercise inserts, closures and reopenings. The option covers page one with 1–100 rows and the supported descending receipt-time orders. Other orders, larger pages, later pages, simultaneous raw data plus history, a customized list or count loader and a customized record converter use the ordinary route. Existing `FASTPATH_PAIRED_COUNTS` and filtered slim-queue options are independent choices. Restore the first-page setting to false and restart the test workers to switch back.

The checks used a source-pinned installed wheel, PostgreSQL 16.16 and 384 timed authenticated full responses at 100k, plus 32 controlled writes. Matching rows, tenant IDs, exact counts, distribution totals and canonical full-response hashes had to agree across configurations on the unchanged fixture. Only the empty response's current-time field was normalized. In three additional installed-site profiles a replaced Python list loader, record converter and registered PostgreSQL loader each returned its marker field and PostgreSQL recorded the ordinary count statement. The synthetic fixture has unique receive times. Production sites should replay their own Python extensions, tied timestamps, statement limits and concurrent load before enabling the option.

To reproduce the live test, check out harness revision `2de82ac9a932c8231d6e97c7ddc4dd3938f0d703`, install the repository's locked Python environment, make PostgreSQL server tools and PgBouncer available, and run `python -I bench/count_page_snapshot.py --disposable-local`. To recheck the retained observations offline at this evidence revision, run `python3 bench/audit_counted_first_page.py bench/results/2026-12-03-coherent-page-{smoke,full}.json.gz` in Bash. [Full matrix](2026-12-03-coherent-page-full.json.gz) · [Small fixture](2026-12-03-coherent-page-smoke.json.gz)
