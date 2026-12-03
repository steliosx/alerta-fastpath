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

### Following a bulk action to completion

The HTTP 202 response carries a task URL. Poll that URL and reconcile the selected alerts against their stored status and history before retrying. After an item fails, the PostgreSQL worker rolls back its unfinished transaction and continues with the next item. If it loses the connection or the rollback fails, the task stops. In either case, earlier commits survive. The worker rechecks the submitting customer’s access when it looks up each alert. An alert that has already moved to a different customer is skipped.

Use a dedicated CPython 3.12 Linux x86_64 virtual environment for the worker experiment. Install PostgreSQL server/client tools and PgBouncer as for the pool matrix. The runner uses a local PostgreSQL cluster with separate application and job databases, one Gunicorn process, and one solo Celery worker. The optional lock adds the worker packages only to this environment. The broker uses Kombu’s SQLAlchemy transport. [Transport documentation](https://docs.celeryq.dev/projects/kombu/en/stable/reference/kombu.transport.sqlalchemy.html)

```sh
bash scripts/install-locked.sh
python -m pip install --only-binary=:all: --require-hashes -r locks/bench-worker.txt
python -m pip check
python bench/bulk_worker.py --disposable-local
python bench/bulk_worker.py --disposable-local --scenario interruption
python bench/bulk_worker.py --disposable-local --scenario desk-load
python bench/bulk_worker.py --disposable-local --scenario lock-timeout
```

The completion experiment records time to HTTP 202 and time to observe a terminal task state separately. On the original code, the first bulk request hit a schema lock. After warming the producer, the worker reported success for a valid two-alert batch but wrote zero acknowledgements. Disabling the unused federation forwarder in a control let one valid item in a mixed batch succeed, but the task still reported success for the whole batch. The corrected default worker stored both valid acknowledgements and reported failure for a mixed batch while preserving the valid acknowledgement. Both selection modes produced the same results. This experiment used an empty federation destination list. Configured federation forwarding still requires HTTP request context.

Revoking the submitting key prevents new submissions. A job accepted earlier still runs with the login and customer scope recorded at submission. In the offline-worker experiment a new request returned HTTP 401 and the broker queue count stayed unchanged. Of three alerts in the previously accepted job, two still belonged to the submitting customer when the worker started. Both were acknowledged. The third had changed customer and its full row stayed intact. Both API-key accounting modes passed.

The lock-timeout experiment holds the first of two in-scope alerts until the job finishes. It checks PostgreSQL’s lock-timeout log, the task’s terminal error, the second alert’s durable ACK and status history, and the complete rows for the locked alert and other-tenant controls. It exercises both selection modes with direct worker connections and a one-connection worker pool.

The interruption experiment stopped the worker after the first acknowledgement committed and PostgreSQL confirmed it was waiting on the second alert. A replacement completed a new task. Four seconds later, the original task still showed `pending`, with no stored result or visible broker message. A new request scoped to the outstanding open alert completed it. The first alert’s full row stayed intact. This demonstrates a recovery procedure for the tested broker and worker settings. Deployments using another transport or acknowledgement policy should repeat the interruption trial.

### Acknowledging an alert while a bulk job runs

On a single PostgreSQL 18.6 laptop, one desk client issued 144 authenticated ACKs on distinct alerts while idle and 144 while the worker was applying a 640-alert bulk ACK. In each run PostgreSQL confirmed that all 144 loaded requests fell between the first and last completed bulk alert. The test compared each alert’s stored history, including actor and note, and all eight matching rows owned by another customer. The two selection modes ran in reverse order on the second pair of fresh database clones.

| Selection | First phase | Idle ACK p95 / p99 | Loaded ACK p95 / p99 | Bulk HTTP 202 | Bulk completion observed |
| --- | --- | ---: | ---: | ---: | ---: |
| Full rows | Idle | 81.8 / 92.1 ms | 144.1 / 169.0 ms | 294 ms | 52.48 s |
| IDs only | Idle | 84.9 / 90.4 ms | 147.1 / 187.8 ms | 296 ms | 52.22 s |
| IDs only | Loaded | 84.8 / 92.6 ms | 147.3 / 162.8 ms | 288 ms | 52.88 s |
| Full rows | Loaded | 82.2 / 89.9 ms | 150.7 / 226.7 ms | 311 ms | 52.99 s |

Selecting IDs changed dispatch by only a few tens of milliseconds here. The desk’s p95 increased in every loaded arm. Each p99 is the second-slowest of 144 requests and varied between runs. The desk client and bulk worker acted on distinct rows on a single laptop. The observed slowdown can include CPU scheduling and database contention. Repeat with your operator and worker acting on an overlapping set of alerts, the connection budget used at each site, and representative network latency. Keep ID selection opt-in. [Machine-readable completion, interruption and latency results](../bench/results/2026-12-03-bulk-worker-laptop.json)

### Choosing the selection and key-accounting modes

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

## Continuing a bulk ACK after a row lock timeout

A real PostgreSQL lock on the first of two west-site alerts reproduced the worker’s failure. The previous worker left both alerts open. With per-item rollback the worker acknowledged the second alert and reported one failure in the two-item task. The locked alert and both east-site controls stayed untouched in all four combinations of direct or pooled worker connections and full-row or ID selection. This exercises a recoverable SQL error on a live connection. [Five-arm PostgreSQL and Celery results](../bench/results/2026-12-03-bulk-lock-timeout-laptop.json)

## Avoiding repeated metadata writes during ACK

An operator ACK can pass through both an action hook and a status hook. With the built-in handlers, each can write back tags and attributes that already match PostgreSQL. `FASTPATH_SKIP_UNCHANGED_ACTION_METADATA` lets these hooks skip the write after checking the exact alert, tenant and current values. It defaults to false. The existing write path still handles custom routing, unknown plugins, attribute cleanup, multiple tags, or legacy IDs with matching prefixes. Loading a single site-defined plugin keeps the original write path. Installations using per-UPDATE database triggers, logical decoding or database auditing should check the effect of fewer row versions before enabling it.

A PostgreSQL 18.6 laptop trial used a four-connection native API pool, one direct-connected Celery worker, 640 bulk alerts, and a foreground desk acknowledging its own alerts. The four arms alternated the setting off, on, on and off, and reversed the idle and loaded phases halfway through. Each arm verified status, history, operator identity, tags, attributes and tenant controls.

| Measurement per arm | Off (two repetitions) | On (two repetitions) |
| --- | ---: | ---: |
| Alert row updates | 5,300 / 5,300 | 2,820 / 2,820 |
| Idle desk ACK median | 70.7 / 69.3 ms | 34.4 / 35.6 ms |
| Desk ACK median during bulk work | 125.4 / 126.7 ms | 56.5 / 58.2 ms |
| Desk ACK p95 during bulk work | 161.7 / 147.2 ms | 132.3 / 139.3 ms |
| Bulk completion, observed | 53.26 / 53.56 s | 29.97 / 31.40 s |

One third of the fixture had two tags and exercised the fallback. Each loaded median and p95 uses 144 requests known to overlap worker progress. The desk and bulk worker touched distinct alerts. Whole-cluster WAL ranged from 3.05 to 4.50 MB and varied substantially between control repetitions. These runs support trying the flag on similar workloads. Measure your own shared-alert contention, table size and tag distribution before enabling it. [Machine-readable samples and persisted row counts](../bench/results/2026-12-03-ack-metadata-native.json)

Direct database connections gave a similar median improvement on the same laptop. Under bulk load the two unoptimized runs took 134.2 and 132.7 ms, and the two optimized runs took 65.8 and 63.1 ms. Bulk completion shortened from 52.5–52.8 s to 29.8–31.4 s. A separate low-rate operator shift was running during this direct-connection comparison. On the hosted PostgreSQL 16.16 machine, bulk completion shortened from 3.00–3.01 s to 2.42–2.50 s. Its loaded median stayed around 12 ms in both modes. The faster hosted worker left fewer foreground requests inside its lifetime. Alert updates per verified desk or bulk ACK fell from 5.69 to 3.04–3.05 there. [Laptop direct](../bench/results/2026-12-03-ack-metadata-direct-laptop.json) · [Hosted direct](../bench/results/2026-12-03-ack-metadata-direct-hosted.json) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47031327273)

The legacy-prefix check matters on large tables. At 100,000 alerts the exact guard used nine PostgreSQL buffers for a custom plan on libc C. With a generic plan it used 933. C.UTF-8, libc en_US and deterministic ICU en-US used 933 with either plan on the original indexes. Adding the optional pattern index reduced custom plans to nine buffers, while a generic plan still used 723. An experimental explicit byte range plus that index used nine even for generic plans and preserved all tested matches. Keep your collation, actual ID formats, connection driver and index configuration in the trial. The shipped feature defaults off and does not install an index. [Plan shapes, buffers and matching-row checks](../bench/results/2026-12-03-ack-metadata-plans-100k.json)

The direct-connection hosted trial used workflow-only commit `28c095e0b2c0cee5f2a92b8ebc751abd30f65cc8`. Its application matches `eb06153`. The laptop direct run shared the host with a low-rate operator shift. Compare paired arms on the same host and connection mode.
## When Celery interrupts a bulk ACK

A prefork worker can reach its soft time limit while an action or status plugin is running. In the previous implementation the worker swallowed the signal under the permissive plugin error policy, ACKed all three selected alerts and reported success. With the fix, reaching the deadline ends the batch with a durable `FAILURE` and the original `SoftTimeLimitExceeded` cause. Earlier committed work survives. A later selected alert stays untouched. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47039305340)

| Hook interrupted on the second alert | First alert | Second alert | Third alert |
| --- | --- | --- | --- |
| Action before the write | ACK and status history committed | Open, original history | Open, original history |
| Status before the ACK write | ACK and status history committed | Open, original history | Open, original history |
| Status after the ACK write | ACK and status history committed | ACK committed, no second status entry | Open, original history |

Each case used the authenticated HTTP producer, PostgreSQL 18.7, Celery 5.7.0, one prefork child, a one-slot application connection pool and a three-second soft limit. A synthetic Python hook recorded the real worker signal. A follow-up task on the same child completed successfully, and both out-of-tenant controls retained their original rows. In these cases, reconcile each selected alert against its status and history before submitting unfinished work. A hard deadline that kills the child or a third-party hook that catches the signal internally needs its own recovery test. [Exact-source results](../bench/results/2026-12-03-bulk-soft-limit-hosted.json)

To reproduce on a disposable PostgreSQL lab, install the optional worker wheels from `locks/bench-worker.txt` and run `python bench/bulk_worker.py --disposable-local --scenario soft-limit`.

## Several customers on an unfiltered desk

When authenticated operators share a queue across 2–16 customer entries, the optional `FASTPATH_MULTI_CUSTOMER_QUEUE = True` setting can use a short indexed read for each customer. It preserves the public cursor, cutoff, page size and customer authorization. The default is off. Additional filters, different site-defined predicates or bindings, single/unrestricted desks and scopes larger than 16 continue through their existing queries.

On a disposable clone, compare the existing layout with an ordering index on `alerts(customer, last_receive_time DESC, id DESC)`. A usable index may already exist under a different name. The application checks its PostgreSQL catalog at worker startup. It requires an ordinary non-inherited alerts table with a single, immediate ID primary key and a ready, valid, unfiltered B-tree with compatible leading columns, sort order, collation and operator classes. If the check fails, the application continues using the existing query. Apply any index using your normal online migration and space/WAL review, then enable the flag and restart the application workers. To roll back, clear the flag and restart the workers before removing an index used by a live installation.

In the mixed trial a global receipt-time ordering index alone was already effective for active customers, while a large and small customer sharing only the tenant index benefited substantially from the new query. Compare p95 and shared buffers for your busiest and quietest desks alongside sender WAL and replica lag. [Qualified configurations, controls and samples](../bench/results/2026-12-03-joint-customer-queue.md)

## Exact counts for existing clients

If an existing client requires exact status and severity totals on every call to `/alerts/count` or `/alerts`, start with the default configuration. For a read-heavy desk with broad scopes and a small number of distinct severity/status pairs, try `FASTPATH_PAIRED_COUNTS = True` in the Python application configuration and restart the workers. PostgreSQL can compute partial counts in parallel while returning the same two distributions. The option defaults to false and needs no migration. To revert it, restore the default and restart the workers.

Measure the authenticated list and count separately for a busy tenant, a quiet tenant and an administrator. Include recent writes, existing index definitions and the foreground ACK deadline. A count-covering index was the larger improvement for quiet tenants. High-cardinality imported labels and competing wide scans favored the original query in some tests. [Measured gains, costs and reproduction](../bench/results/2026-12-03-exact-counts.md)

## Single-customer queues filtered by status or severity

`FASTPATH_FILTERED_QUEUE_FIELDS` is an optional list or tuple of field names. For example, set `FASTPATH_FILTERED_QUEUE_FIELDS = ['status']` for desks using a single exact status. The empty default keeps the current filtered query. The application checks each requested field independently at startup using the active database schema. The status option requires a valid, ready, non-partial B-tree beginning with `(customer, status, last_receive_time DESC, id DESC)`, using the columns’ collations and PostgreSQL’s default operator classes for the exact column types. Severity uses the same layout with `severity` in place of `status`. The two ordering keys may also use a compatible reverse scan. A global time index, a customer-only time index or a partial open-status index cannot activate the option.

A matching index lets PostgreSQL start from one customer and one filter value in descending receipt order. Only a single-customer ordered page with the standard authorization builder and exactly one value in its sole status or severity picker can use the extra equality. The normal authorization predicate, cutoff, seek and lookahead still apply. Shared-customer queues, custom visibility expressions, counts, text searches and combined pickers use their usual query.

Compare index space, sender write/WAL cost and both first-page and continuation latency on a disposable clone. Use your normal database migration process for any chosen index and restart the application after changing the index or field setting. To roll back, remove the field and restart workers before dropping an index they were using. Each application instance caches its startup result until it is restarted.

On two hosted PostgreSQL versions a matching status index shortened the initial single-customer old-ACK page from 34–38 ms to 2–3 ms even with the global order index also present. The index added about 8.27 MiB and 5.6–6.2% WAL in the measured sender workload. [Installed-wheel qualification, scoped continuations and write costs](../bench/results/2026-12-03-filtered-queue-admission.md)

## Exact counts and full rows from one snapshot

A client that always consumes the full first `/alerts` page can try `FASTPATH_CONSISTENT_FIRST_PAGE = True` in its Python configuration. It returns the matching rows and both distributions from one PostgreSQL statement. This prevents a concurrent closure or reopening from changing the membership between two separate reads. No schema migration is required.

The option defaults to false. It covers the first 1–100 records ordered by descending receipt time, optionally followed by ascending resource. Later pages, other orderings, requests for raw data and history together, custom model or record loaders and incompatible site query bindings use the existing path. Tied rows without a further public sort key retain their unspecified relative order. Separate HTTP requests still observe separately committed states. PostgreSQL applies a configured statement timeout to the entire combined operation, so include it when testing wide or heavily filtered pages.

With normal indexes and a 50 ms application-to-database link, the measured full ten-alert page improved from 322 to 272 ms for a large tenant and from 312 to 261 ms for a quiet tenant. With a writer-local database and the same indexes, the corresponding measurements were 13.9 to 13.1 ms and 2.8 to 3.1 ms. Choose this option for the consistency requirement or a demonstrated network saving. Restart test workers with the setting false to restore the two reads. [Plans, alternatives and reproducible cases](../bench/results/2026-12-03-first-page-plans.md)

## Reject accidental wide time searches on the standard full alert list

Set `FASTPATH_STRICT_ALERT_DATE_FILTERS = True` in your Python configuration to make authenticated `GET /alerts` reject an invalid, empty or repeated `from-date` or `to-date` with HTTP 400 before it searches alerts. Handle this response as an invalid request. Each explicit bound may appear once. Use UTC with one to six fractional digits, for example `2025-01-01T00:00:40.000Z` for an exact second. Existing accepted spellings still work.

The full list compares `last_receive_time > from-date` and `last_receive_time <= to-date`. Its PostgreSQL adapter **truncates both bounds to milliseconds**. For example, `.123001Z` and `.123999Z` both bind as `.123Z`. Use whole millisecond boundaries when clients and the full list must agree. The queue's `as-of` preserves microseconds. [Installed-wheel evidence and examples](../bench/results/2026-12-03-strict-alert-dates.md)

The default is false. An omitted lower bound leaves the interval open and an omitted upper bound uses request time. With the flag off, the standard route applies those same defaults to malformed bounds. The opt-in covers the shipped PostgreSQL full-list query builder and timestamp parser. A site that replaces either retains its own semantics. Other endpoints retain their existing parameter handling.
