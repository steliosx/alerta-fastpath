# When one snapshot makes an operator page slower

**Keep the single-statement first page opt-in, and qualify it against the site's PostgreSQL statement timeout.** One busy tenant's ordinary 100-alert page took 94.86 ms at the median; the optional combined count/page took 134.33 ms. Under an 86 ms per-statement deadline, the same ordinary page succeeded in all 24 held-out requests. The combined page failed in all 24 with a PostgreSQL timeout and HTTP 500. Each ordinary request could finish both of its shorter statements within their individual deadlines. [100k hosted trial](https://github.com/steliosx/alerta-fastpath/actions/runs/47077935888) · [Raw timings and statement statistics](2026-12-03-public-first-page-tail-risk.json.gz)

## Full authenticated HTTP

The 100,000-row fixture had 79,680 alerts in the busy customer, plus 400 imported alerts in another customer's queue with the same last-received timestamp. Each of the 400 had a 16 KiB synthetic raw payload and 64 history entries. Calls used the same installed Fastpath wheel at `995739cf79ef7fc148889c4601f63e59f647cdb8`, toggling only the consistent-first-page option within each database layout. PostgreSQL 16.16 and the application shared a four-CPU runner with loopback HTTP and Unix-socket database access.

| Request | Database indexes | HTTP p50 ordinary → combined | HTTP p95 ordinary → combined | Relevant SQL execution per request, ordinary → combined |
|---|---|---:|---:|---:|
| Busy newest ten | Base | 88.48 → 124.37 ms | 90.26 → 127.69 ms | 83.97 → 120.30 ms |
| Busy open 100, receipt time plus resource | Base | 94.86 → 134.33 ms | 95.48 → 137.52 ms | 87.55 → 126.83 ms |
| Busy open 100, receipt time plus resource | Three added indexes | 73.69 → 112.00 ms | 74.73 → 114.89 ms | 66.70 → 104.55 ms |
| Empty tenant, newest ten | Base | 55.72 → 29.85 ms | 58.81 → 30.97 ms | 51.82 → 26.10 ms |
| Busy exact resource with zero matches | Three added indexes | 2.88 → 3.21 ms | 3.09 → 3.32 ms | 0.02 → 0.03 ms |
| Tied 100 with full raw data, 1.72 MB | Three added indexes | 14.14 → 15.55 ms | 15.28 → 17.80 ms | 2.17 → 3.22 ms |
| Tied time, resource tiebreaker, 100 with history, 2.21 MB | Three added indexes | 159.24 → 162.17 ms | 176.04 → 180.20 ms | 11.56 → 12.12 ms |

The added indexes were `(customer,last_receive_time DESC,resource)`, `(customer,status,severity) INCLUDE(last_receive_time)` and `(customer,resource)`. The table uses 4 MB `work_mem`. At 128 KiB the broad 100-row request still regressed, from 95.07 to 135.08 ms on the base layout and 73.48 to 112.91 ms with the indexes. The measured statements recorded zero temporary block reads and writes in both memory configurations. The wide raw and history cases provided a substantially smaller difference than the broad, shallow hot-tenant query. The unindexed empty tenant benefited because a zero-count result could skip the detail scan.

Each no-timeout cell contains twenty retained responses across opposite visit orders, after one warm-up per visit. The 1,120 timed responses all passed the authorization and page oracle. For each visit, `pg_stat_statements` recorded exactly ten complete count statements and ten complete page statements in the ordinary method, or ten combined statements. SQL values in the table are medians of the two visits' mean execution times, adding both SQL components for the ordinary route. They exclude switch and auth lookups, planning, Python and transport. For unique public order, the entire canonical JSON had to match across every visit and layout. An empty page's live request timestamp was normalized. For the single-key tied page, we checked all returned IDs, scope, uniqueness, time, full raw payload length and complete public counts. The public sort does not guarantee ID order at equal timestamps.

## What a database deadline changes

The deadline cell used the busy tenant's full open 100-alert page, base layout and normal 4 MB work memory. With no timeout, the largest ordinary component averaged 44.00 ms and the combined statement averaged 126.83 ms. The fixture froze the midpoint, rounded up to 86 ms, before making new HTTP requests through fresh Gunicorn processes in reversed orders. Ordinary successes took 91.45–95.08 ms end to end. Combined errors arrived in 97.51–100.88 ms; all responses explicitly named statement timeout. The deliberately chosen limit demonstrates the mechanism. It does not estimate the proportion of real sites using a particular deadline.

A site evaluating this candidate should keep its real database guard in place, measure the longest **single** query as well as full HTTP under concurrent requests, include its busiest tenant and check returned error status. Verify both scoped empty results and wide populated pages. A remote application can trade reduced round trips for greater SQL time; this runner measured the database and app on the same host. The 100k study pinned the earlier source. Requalify timing after a query rewrite or platform change.

## Existing PostgreSQL enum columns

An independent 1,000-row study started two separately installed wheels against a schema with custom enum types for both severity and status. The ordinary public API returned correct per-customer distributions under both wheels. The previous combined implementation returned `{"{":250,"c":499}` for the east customer's severities and mislabeled the status keys too, even though its total of 749 remained correct. Its SQL sent arrays of a custom enum type, for which the default driver returned a string. The repaired wheel at `981d79156a5aa6af3fffa62d455322ab1194c180` sent text labels. Both methods then returned `{"critical":250,"normal":499}` and `{"ack":150,"open":599}`. East, west, a NULL-only tenant and an absent tenant all passed. [Exact-wheel enum run](https://github.com/steliosx/alerta-fastpath/actions/runs/47078499756) · [Raw results](2026-12-03-public-first-page-enums.json.gz)

The corrected source also falls back when custom PostgreSQL parsers use positional bindings, `None`, or a reserved bound name. It preserves the computed distributions on an empty page sentinel. All 11 focused request-flow tests passed from an independent archive of that revision.

## Reproduce

Use the [independent stress fixture](../count_page_tail_risk.py) at `c3ff6f4` on a disposable Linux runner with locked Python 3.12 dependencies and PostgreSQL 16. Set `FASTPATH_PG_BINDIR` to the PostgreSQL bin directory. Run `python -I bench/count_page_tail_risk.py --disposable-local > result.json` and `python bench/summarize_page_tail_risk.py result.json`. The [focused compatibility fixture](../first_page_custom_types.py) at `2890f37` uses the same setup and takes `--disposable-local`. Its equivalent manual workflow input is `enum_only=true`. The raw artifacts include exact installed wheel hashes. The first attempted stress run stopped at startup of the timeout worker because of a fixture-only libpq URI encoding error. The corrected run above completed all cells.
