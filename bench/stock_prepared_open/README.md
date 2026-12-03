# Stock Alerta open queues with transaction pooling and prepared requests

This is a manually invoked synthetic experiment for maintainers who run the official Python Alerta Server 9.1.0 package. The app uses PostgreSQL, Gunicorn and its installed psycopg2 backend. The additional Psycopg 3 client lives outside the app's import path. See the [previous open-queue study](../results/2026-12-03-upstream-open-customer.md) for the partial-index DDL, index size and write costs.

[Hosted findings, plan choices and timing tables](../results/2026-12-03-stock-prepared-open.md)

## Reproduce the matrix

Use an isolated Linux x86-64 runner with Python 3.12, PostgreSQL 18 and PgBouncer with native protocol-level prepared statement support. Make `pgbouncer` accessible on PATH. Run with an unprivileged user and enough free disk for private physical clones of a 100,135-row fixture. The script creates a private temporary directory and installs the checksum-pinned upstream wheel. PostgreSQL and PgBouncer use Unix sockets in that directory. Gunicorn binds a private loopback port. The SQL oracle, HTTP clients and plan diagnostics use synthetic data and temporary bearer tokens.

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
bash bench/stock_prepared_open/run.sh /tmp/stock-prepared-open.json
python bench/stock_prepared_open/summarize.py /tmp/stock-prepared-open.json
```

The workload alternates no added index, partial index, partial index, no added index on fresh clones. Each of two populations is measured independently. The two transport visits swap order on successive clones. Each HTTP visit uses one identical Gunicorn worker with two threads, one requesting client, two warmups and ten measured responses per case. The index is `CREATE INDEX lab_open_customer ON alerts(customer) WHERE status='open'`. Each clone sees the same 7,692 duplicate-count updates before timing. We check the first ten IDs in their exact public order and the scoped severity and status histograms, including empty and closed controls. The list uses an explicit fixture time ceiling. The independent count retains its usual unbounded time range so that eligible NULL and future receipts appear there. Full HTTP responses must hash identically across all matched visits, with the empty-result request clock normalized. A second set of requests captures real PostgreSQL auto_explain plans outside the timing samples.

The driver also reuses two captured statements for separate SQL diagnostics. It preserves the complete upstream severity-sorted page and standalone severity histogram, changing only the stored open or closed literal and the authorization scope into the stated parameters. A direct Psycopg 3 client and a transaction-pooled client execute the prepared statement. Each result is checked against the same scoped SQL oracle. A second client holds the previously used backend to prove the pool can assign a different backend to the original client and still execute the same named statement. Initializer queries, plan inspection and reporting are excluded from the diagnostic query timings.

## Repeat on your own installation

1. Identify the exact status and customer scope your desk uses. Measure both an open-only list and its separate count, before and after an incident. An index that is attractive when 0.2% of rows are open can have a different cost when 25% are open.
2. On a representative copy, compare authenticated HTTP list and count results through the actual connection path. Keep the same data, scopes, page size, Gunicorn workers and request concurrency. Validate ordered IDs, tenant isolation, counts and response shapes before comparing warm medians and tails.
3. Check how PostgreSQL sees the query, using a controlled session or low-rate sample on the copy. Check whether PostgreSQL receives a literal, an unnamed parameterized statement, or a reusable named statement. Python uses placeholders for each of these client behaviors. [Psycopg client- and server-side binding](https://www.psycopg.org/psycopg3/docs/basic/from_pg2.html#server-side-binding)
4. If you use a prepared dashboard query, execute it with real customer and status distributions. In the same session compare `plan_cache_mode=auto`, `force_custom_plan` and `force_generic_plan` for diagnosis. Below is a reduced standalone count probe. The full fixture also inspects the actual upstream sorted-list query and its grouped counts.
5. For PgBouncer, verify the mode and version, the effective `max_prepared_statements`, the client library's preparation method and whether the client crosses transaction boundaries. PgBouncer's cache tracks protocol-level named statements. A SQL-level `PREPARE` run in one backend session has different lifetime and routing implications. [PgBouncer prepared-statement settings](https://www.pgbouncer.org/config.html#max_prepared_statements) · [Psycopg preparation controls](https://www.psycopg.org/psycopg3/docs/advanced/prepare.html)
6. Measure the price of status transitions. The earlier upstream study recorded additional WAL and lost HOT updates when rows entered or exited the partial index. Scale that evidence to the site's transition rate and repeat it if the write mix differs. [Write measurements](../results/2026-12-03-upstream-open-customer.md#storage-and-writes)

Run this reduced diagnostic on a representative copy in one PostgreSQL session. Substitute your real scopes as bind values in the full application. The example rolls back its transaction and removes its session-owned statements.

```sql
BEGIN READ ONLY;
PREPARE desk_by_status(text[], text) AS
  SELECT severity, count(*) FROM alerts
  WHERE customer = ANY($1) AND status = $2 GROUP BY severity;
PREPARE desk_open(text[]) AS
  SELECT severity, count(*) FROM alerts
  WHERE customer = ANY($1) AND status = 'open' GROUP BY severity;
SET LOCAL plan_cache_mode = force_custom_plan;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE desk_by_status(ARRAY['east'], 'open');
SET LOCAL plan_cache_mode = force_generic_plan;
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE desk_by_status(ARRAY['east'], 'open');
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE desk_open(ARRAY['east']);
DEALLOCATE desk_open;
DEALLOCATE desk_by_status;
ROLLBACK;
```

A PostgreSQL partial index is eligible when the query implies its predicate at planning time. A generic plan used for arbitrary status values must also return closed alerts when asked. A dedicated open-only statement can keep the status fixed while binding the tenant and every user-controlled value. PostgreSQL's automatic plan choice uses estimated costs and can depend on the first executions on a given backend. Use session-local settings to compare these behaviors on a copy. [PostgreSQL partial indexes](https://www.postgresql.org/docs/18/indexes-partial.html) · [Custom and generic plans](https://www.postgresql.org/docs/18/sql-prepare.html)
