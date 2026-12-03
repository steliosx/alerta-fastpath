# Operator queue

Use `GET /alerts/queue?status=open&page-size=25` to render the first screen. The endpoint requires the same alert-read scope and applies the signed-in user's customer visibility. Each result includes ID, resource, event, environment, severity, status, service, customer, duplicate count, last receipt time and update time. Fetch `/alert/<id>` when the operator opens the full alert.

Use exact `resource`, `event`, `environment`, `severity`, `status` or `service` parameters for picker selections. Repeat one parameter to match any listed value and combine different parameters to narrow the result. For example, `?environment=Production&severity=major&severity=critical` matches either severity in Production. The `q` and `q.df` parameters retain the existing query language. Use `q=resource:node` or `q=event:load` for a case-insensitive substring. For services, `service=Backup` selects an exact member. Use `service-contains=ack` to find a literal substring within a single service label. Punctuation such as `%` and `_` remains literal in this filter.

For a pasted receipt use `?receipt-id=<last-receive-id>`. Use `?id-prefix=<prefix>` to search the original ID and most recent receipt ID case-insensitively. Prefix text is literal. Customer scope applies to both forms.

## Pagination and totals

Rows sort by most recent receipt, then descending ID to break ties. Follow the returned `nextCursor` with the same filters and credentials when `more` is true. Pages support 1 to 100 alerts and default to 25. Each signed cursor expires after eight hours and binds the caller, visible customers, search and receipt-time cutoff. Configure the same strong application secret on all workers and sites serving a queue.

The `asOf` timestamp excludes later receipts throughout a page sequence. Earlier rows can still disappear when re-received, deleted or changed to a different status. Restart from page one to see current state. Request `/alerts/queue/count` with the same filters and `as-of=<asOf>` when a total or severity/status chart is needed. The count and page are separate reads of current rows.

## Reproduce the index trial

Run `.venv/bin/python bench/queue_index_trial.py --disposable-local --rows 100000 --samples 8` in the Git checkout with the project dependencies, PostgreSQL utilities and PgBouncer available. The harness creates a private socket-only cluster. It compares legacy and queue reads on four copies of the same fixture, verifies ordered IDs and customer, and reports raw samples, response sizes, SQL plans, index bytes and WAL for 256 changed rows after a checkpoint. No candidate index is installed on the application database. Changing tenant cardinalities, open-alert fraction, receipt/prefix frequency, storage and write traffic can change which indexes are worth keeping.

## PostgreSQL 18.6 laptop results

On a disposable 100,000-row database, one customer had 10,000 open alerts. The queue and the existing full-list API returned the same ordered IDs on the first page and page 20. The following values are median authenticated Flask test-client times from eight warm samples, with 10 rows per page. These times include key accounting and JSON serialization on the same laptop.

| Read | Existing API, seed indexes | Queue, seed indexes | Queue, active index only | Queue, paste indexes only |
| --- | ---: | ---: | ---: | ---: |
| First page | 122.09 ms | 51.59 ms | 25.78 ms | 55.33 ms |
| Page 20 | 132.20 ms | 38.39 ms | 25.80 ms | 77.11 ms |
| Exact last receipt | 135.37 ms | 49.63 ms | 43.92 ms | 13.83 ms |
| Pasted prefix | 102.21 ms | 46.68 ms | 38.74 ms | 12.85 ms |

The full first page used 8,411 bytes and the queue used 3,574. The active index on customer, descending receipt time and ID for open alerts occupied 1.55 MB. Three equality/prefix indexes occupied 17.79 MB. After a checkpoint, updating 256 rows generated 4.78 MB of WAL with the seed indexes, 5.13 MB with the active index, 9.58 MB with the paste indexes and 9.92 MB with both. The after-checkpoint write samples include full-page images. Use the expected paste frequency and asynchronous replica bandwidth when deciding whether to install a candidate. [Per-arm samples, full SQL plans and write proxy](../bench/results/2026-12-02-operator-queue-index-laptop.json)

## Bulk operations and API-key contention

`FASTPATH_BULK_ID_BATCHES` defaults to false. Enabling it selects up to 1,000 IDs under the caller's scope in the requested sort order. Synchronous status work loads up to 64 alert records at a time, rechecking the customer on each batch and running individual status hooks. If a selected alert disappears or moves outside the caller's scope before its batch is read, it is skipped. The asynchronous action route queues the ordered IDs and the customer scope in its existing single Celery message. Custom PostgreSQL backends overriding alert loading retain their original path.

`FASTPATH_ATOMIC_KEY_USAGE` also defaults to false. The candidate uses one PostgreSQL statement to lock and validate the credential row and account for a successful credential check, with an explicit commit. Expired, missing and revoked keys cannot authenticate. A valid key denied access to a route still counts as one use. The check returns the usage fields as they stood before this request and retains legacy handling of nullable expiry and count. There is no cross-request credential cache or delayed usage counter. Existing caller-owned transactions and custom accounting implementations use the prior code path.

Run `.venv/bin/python bench/operator_auth_bulk.py --disposable-local --samples 64 --repetitions 2` to exercise 1 and 8 clients and compare shared and per-client credentials. Every client check has an identity, scope and usage-count readback. The bulk trial compares a 130-alert status change and the producer side of a 1,000-ID action dispatch. The Celery broker and worker are outside the measured path.


On a 2,500-row lab with key accounting held at its baseline for the bulk measurements, selecting and queuing the 1,000 IDs took 40.62 and 42.89 ms with ID selection versus 58.68 and 50.92 ms with full hydration. The 130-row status change took 2.14 and 2.42 seconds in batches versus 2.04 and 2.16 seconds without. Choose batching for bounded memory or action dispatch, and benchmark the synchronous status path with installed plugins. Peak process memory was not measured here.

With eight clients the shared key served 47–71 verified requests/s across the four arms, compared with 189–258 requests/s using individual credentials. Every increment reconciled. The single-statement accounting switch produced mixed throughput across trials. Prefer individual least-privilege credentials per independent client when appropriate, and keep atomic accounting off unless representative measurements support it. These laptop runs shared host capacity with other bounded experiments. [Paired samples with isolated bulk accounting](../bench/results/2026-12-02-operator-auth-bulk-isolated-laptop.json) · [Earlier trial with both switches paired](../bench/results/2026-12-02-operator-auth-bulk-laptop.json)

## Substring search trial

Run `.venv/bin/python bench/operator_substring.py --disposable-local --rows 100000 --samples 4` with the PostgreSQL `pg_trgm` extension available. The baseline uses the actual queue statement. The candidate adds GIN trigram indexes on resource and event. Its experimental service projection stores each distinct label per alert in a private table, indexes label trigrams and maintains the projection via a trigger. Only the service predicate changes on this arm. A search cannot join fragments across neighboring service labels.

The harness checks every matching ID for the current customer and then times the eleven-row query used for a ten-row page with lookahead. The 1-, 2-, 3- and 9-character terms have different selectivity. Filter by the same term when comparing the two arms. `absent` should match nothing. Service `%_` must match literal punctuation. The 256-row update changes all three indexed fields and records total WAL position movement including service-trigger writes. The optional indexes and service table exist only in the disposable trial.

On this laptop, the warm SQL medians in milliseconds were as follows. Each cell gives baseline → candidate. Terms matched 21,000 (22,000 for service), 11,000, 4,000 and 1,000 of the 50,000 visible alerts respectively. Each page still returned only the 11 newest rows.

| Field | 1 char, `x` | 2 chars, `xy` | 3 chars, `xyl` | 9 chars, `xylophone` | No match, `absent` |
| --- | ---: | ---: | ---: | ---: | ---: |
| Resource | 140.32 → 73.15 | 99.59 → 142.20 | 96.11 → 21.01 | 76.58 → 3.28 | 59.64 → 0.34 |
| Event | 78.85 → 133.76 | 97.67 → 99.81 | 74.98 → 8.90 | 66.81 → 3.84 | 49.99 → 0.30 |
| Service element | 121.19 → 135.45 | 114.18 → 106.97 | 103.65 → 105.87 | 107.35 → 145.93 | 117.59 → 0.53 |

PostgreSQL chose the resource/event trigram indexes for the selective 3- and 9-character terms and for misses. It scanned for shorter scalar terms in this fixture. The indexed service projection helped the miss but gave little benefit on typical matching searches. The combined candidate occupied 38.02 MB and generated 10.17 MB WAL versus 5.71 MB after a checkpoint for 256 updates. Roughly 30.79 MB of the added storage belongs to the service table and its indexes. Try resource and event trigram indexes individually on your own workload first. Keep direct per-element matching for service on this evidence. [Scoped results, selected indexes, byte costs and samples](../bench/results/2026-12-02-operator-substring-laptop.json)

### Service-label search index experiment

Run the expression-index trial to see whether your desks need a tenant/receipt ordering index, a substring index, or both. It measures the first ten visible alerts through `GET /alerts/queue` and the grouped severity/status totals through `GET /alerts/queue/count`. A real Gunicorn worker authenticates a separate read key for each synthetic tenant. The fixture exports the tested application revision into its private directory and changes only the candidate's service predicate. The benchmark creates its indexes in fresh PostgreSQL clones.

```sh
python -m unittest discover -s fastpath_tests -p 'test_service_element_search.py'
python bench/service_element_search.py --disposable-local --rows 1000 --samples 3 > service-1k.json
python bench/service_element_search.py --disposable-local --rows 100000 --samples 5 --order forward > service-100k-forward.json
python bench/service_element_search.py --disposable-local --rows 100000 --samples 5 --order reverse > service-100k-reverse.json
```

Use the Fastpath benchmark environment with PostgreSQL server tools, pg_trgm, Gunicorn and the repository's pool-matrix prerequisites. `TMPDIR` may point to a short private disk-backed directory. The database is reachable only through the trial's private Unix socket. The measured API uses a loopback listener and a native pool of four.

The first arm uses the shipped per-member `EXISTS` predicate. The second adds a B-tree on `(customer, last_receive_time DESC, id DESC)`, which lets PostgreSQL walk a single tenant's newest rows before testing their labels. The third retains the B-tree and adds one GIN trigram index on a function that joins `text[]` elements with the U+001F unit separator. That function accepts only `text[]`, fixes its search path and uses a built-in separator. The candidate applies the same literal `ILIKE` pattern to the joined text, then always applies the original per-member predicate. A query containing the separator can otherwise match across adjacent labels. Short needles and needles without three consecutive ASCII letters or digits retain the direct predicate.

The timed database uses UTF-8 with the C locale. PostgreSQL's original per-label match determines Unicode and case behavior. The trial separately checks edge rows under a small set of installed deterministic collations. Those observations cover the recorded strings. A deployment using another locale or ICU version needs its own verification. The fixture compares every matching ID in order and both count distributions for both tenants before and after label updates, tenant transfers, an insert and a delete. Results record the HTTP samples, plans captured from the actual application SQL, index bytes, immediate mutation WAL and WAL from flushing pending GIN entries. [Trial and fixture](../bench/service_element_search.py)

The 1,000-row functional run passed all three arms. Every tested ID and count matched before and after writes. With adjacent labels `fron` and `tier`, joined-text matching alone incorrectly accepted a search for `fron<U+001F>tier`. The original per-label predicate rejected that alert while retaining an alert containing the separator within one label. The small C, C.utf8, Turkish ICU and root ICU fixtures all exhibited this distinction. The laptop was shared during this smoke, so use it for correctness and inspect the larger runs for performance. [Functional results](../bench/results/2026-12-03-service-label-1k-functional.json)

#### What the 100,000-alert run showed

Keep the direct predicate for a general-purpose operator search. The extra trigram index was effective for rare names and misses. It slowed a common name even though the same query, tenant and results were used. Three consecutive ASCII letters identify an eligible trigram, but tell us little about how many rows that trigram will select.

The table gives ranges of the two run medians in milliseconds. Each median covers five authenticated HTTP requests for the west desk. Both orders ran sequentially on the same standard Ubuntu 24.04 GitHub runner with PostgreSQL 16.16, C locale and UTF-8. Each order created fresh disposable databases. There were 50,000 visible alerts per tenant. The earlier laptop 100k trial was interrupted on a high package-temperature reading and contributes no performance figures.

| Term | West matches | Shipped page / count (ms) | Ordering index page / count (ms) | Ordering + guarded GIN page / count (ms) |
| --- | ---: | --- | --- | --- |
| `quasar` | 100 | 60.2–60.4 / 60.1–60.2 | 57.0–59.2 / 56.6–58.7 | 2.91–2.97 / 2.73–2.74 |
| `skylark` (miss) | 0 | 60.0–60.3 / 59.9–60.7 | 56.2–58.4 / 56.7–58.6 | 2.13–2.20 / 2.03–2.15 |
| `disk%_!queue` | 198 | 61.4–61.8 / 60.9–61.4 | 57.3–59.7 / 57.1–59.2 | 3.48–3.51 / 3.22–3.31 |
| `main` | 27,740 | 61.3–61.8 / 57.2–57.4 | 59.3–61.4 / 54.4–55.9 | 81.5–81.8 / 77.2–78.0 |
| `p` (guard bypass) | 27,740 | 64.4–64.7 / 59.7 | 65.0–65.2 / 60.5–60.7 | 64.6–65.2 / 59.9–60.3 |
| `%_!` (guard bypass) | 198 | 60.7 / 60.4–60.9 | 57.5–59.4 / 56.9–59.3 | 57.5–57.6 / 57.4–58.0 |

In the forward run, the rare page touched 5,729 shared blocks with the ordering index and 164 with the GIN candidate. The miss fell to 11 blocks. For `main`, the planner used both indexes; touches fell to 5,210 while execution time rose. The service search still had to check every candidate against its individual array members. The trial makes no latency-percentile claim beyond the recorded medians. [Forward plans and samples](../bench/results/2026-12-03-service-label-100k-hosted-forward.json) · [Reverse plans and samples](../bench/results/2026-12-03-service-label-100k-hosted-reverse.json) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47038103228)

On the 100k fixture the B-tree occupied 7.36 MiB and the GIN added 2.58 MiB. After a checkpoint, 256 updates including tenant transfers, one delete and one insert generated about 2.62 MiB of WAL on stock, 2.69 MiB with ordering alone, and 2.84 MiB with both indexes. Explicitly flushing the remaining GIN pending entries generated another 0.08 MiB. Including that flush, the GIN arm generated about 8.6% more WAL than the ordering-only arm. Deployments considering this index should repeat both directions with the desk's common terms, misses, tenant sizes and real label-update frequency. Where operators select a known service, the existing exact `service=` filter avoids the need for substring matching.

### Ordered pages for a single authorized customer

The broad candidate for the built-in PostgreSQL query builder supplements a principal scoped to one customer with a redundant scalar equality along with the original customer-array visibility check. Both values come from the authenticated principal. A B-tree on `(customer, last_receive_time DESC, id DESC)` can then deliver rows for that customer in the cursor's order. The application creates no index during a request. The multi-customer and global paths retain their original SQL and bindings. A custom query builder that implements different visibility rules also retains its existing predicate.

In the controlled experiment each database contained 100,000 alerts. The fixed cutoff admitted 49,434 alerts for each single-tenant desk, 98,868 for the two-tenant token and 99,030 for the global desk, including 162 with no customer. The empty tenant saw zero. Each arm checked every matching ID in order, severity/status totals, the first two pages with tied receipt times and rejection of a cursor issued to another principal. Both versions used the original per-service-member `EXISTS`. None of the four arms contained a GIN index.

On PostgreSQL 16.16, with the receipt-order B-tree present, the trials measured the following times for the first ten alerts.

| Single-tenant filter | Matches | Shipped median range | Scalar-equality median range |
| --- | ---: | ---: | ---: |
| No filter | 49,434 | 25.72–25.82 ms | 2.57–2.84 ms |
| Common service substring | 27,693 | 61.94–62.20 ms | 2.79–3.02 ms |
| Rare service substring | 99 | 59.56–59.85 ms | 8.19–8.33 ms |
| Single-character substring | 27,693 | 71.23–71.76 ms | 2.91–3.29 ms |
| Missing substring | 0 | 59.37–59.44 ms | 54.40–55.39 ms |
| Service, free-text, severity and status together | 26,766 | 68.43–68.78 ms | 3.92–4.34 ms |

The common page touched 17 shared blocks with the scalar equality versus 5,364 before. The unfiltered page fell from 14,088 to 11. An absent substring exhausted the ordered tenant scan and increased touches from 5,364 to 37,753, even though its warm median improved. The shared-block counters include repeat visits. Measure cold I/O separately if missing terms are common on a larger working set. The common count still visited every matching alert, and its indexed median moved from 56.50–57.26 to 55.54–55.89 ms. The single-tenant cases with stock indexes generally cost about 0–1 ms more on this runner. The large first-page gains depend on the composite B-tree. [PG16 forward](../bench/results/2026-12-03-singleton-queue-pg16-forward.json) · [PG16 reverse](../bench/results/2026-12-03-singleton-queue-pg16-reverse.json) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47039388337)

PostgreSQL 18.7 produced the same complete ID digests and authorization results as PostgreSQL 16.16. With the B-tree, the common page fell from 59.85–64.62 to 3.05–3.06 ms, the plain page from 33.90–34.05 to 2.85–3.20 ms, and the rare page from 60.84–61.54 to 8.81–9.14 ms. Missing substrings increased from 57.18–58.72 to 63.99–66.54 ms. Common counts stayed near 56–57 ms. On this evidence, the unfiltered singleton page is the lowest-risk default. Leave arbitrary search predicates on the shipped path where misses are frequent or the tenant-ordering index is unavailable. The two PostgreSQL majors ran on separate hosted machines. Compare query forms within each run. [PG18 forward](../bench/results/2026-12-03-singleton-queue-pg18-forward.json) · [PG18 reverse](../bench/results/2026-12-03-singleton-queue-pg18-reverse.json) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47040304561)

To repeat with the current application's worker and PostgreSQL version, keep the reference revision available to `git archive`. Each run creates fresh private databases and exercises both application versions with and without the B-tree. Each range above spans two medians from opposite orders, each based on five HTTP requests per case.

```sh
python -m unittest discover -s fastpath_tests -p 'test_singleton_queue_bench.py'
python bench/singleton_queue.py --disposable-local --rows 100000 --order forward > singleton-forward.json
python bench/singleton_queue.py --disposable-local --rows 100000 --order reverse > singleton-reverse.json
```
