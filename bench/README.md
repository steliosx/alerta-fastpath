# Compare duplicate alert ingestion

The runner times authenticated `POST /alert` requests against three disposable Alerta APIs on `127.0.0.1`. Run it once with one client to see single-request latency and once with eight clients to see throughput with eight independent resources. Each client updates its own resource in sequence. Contention on one shared alert needs a separate workload.

## Prepare three comparable services

Use a private PostgreSQL lab cluster with the same PostgreSQL version, collation, server settings and hardware for each arm. Bind the API processes directly to loopback. Use an isolated host or network namespace with synthetic data and local plugin destinations. Enable the same authentication and plugins on every arm. Record the exact source commits, Python and dependency versions, Gunicorn worker class/count, enabled plugins, database configuration, seed row count and schema/index inventory with each trial. [Fastpath installation and service configuration](../docs/run.md)

1. Initialize a template database with the stock Alerta schema. Add the representative synthetic alerts, history and API-key population you intend to evaluate. A freshly initialized database with zero existing alerts is suitable for a functional smoke result. Record the template size and retain the same seed for repeated performance trials.
2. In the template's disposable service environment, register `bench@example.invalid` in `ADMIN_USERS`. Create an expiring key with the two scopes used by this workload. Run the following outside the checkout. The temporary directory holds only lab artifacts.

   ```bash
   umask 077
   bench_dir=$(mktemp -d)
   alertad key --username bench@example.invalid --scope read:alerts --scope write:alerts \
     --duration 7200 --text 'Disposable ingest comparison' > "$bench_dir/ingest.key"
   ```

3. Analyze the populated template and stop its API workers so PostgreSQL can clone it. Run the following from the Fastpath checkout with the PostgreSQL client configured for the disposable cluster that owns `fastpath_bench_seed`. Each listener gets its own writable clone. The stock arm uses the original schema. Apply the ID-prefix index to the tuned and candidate clones before starting the servers. The file also analyzes the alerts table. Run `ANALYZE alerts` on the stock clone at the same stage.

   ```bash
   psql -X -v ON_ERROR_STOP=1 -d fastpath_bench_seed -c 'ANALYZE'
   createdb -T fastpath_bench_seed fastpath_bench_stock
   createdb -T fastpath_bench_seed fastpath_bench_tuned
   createdb -T fastpath_bench_seed fastpath_bench_candidate
   psql -X -v ON_ERROR_STOP=1 -d fastpath_bench_stock -c 'ANALYZE alerts'
   psql -X -v ON_ERROR_STOP=1 -d fastpath_bench_tuned -f bench/sql/id-prefix-index.sql
   psql -X -v ON_ERROR_STOP=1 -d fastpath_bench_candidate -f bench/sql/id-prefix-index.sql
   ```

4. Configure three independent processes with separate virtual environments and their respective clone URLs. Ports 8101 and 8102 serve the same pinned stock Alerta v9.1.0 build. Port 8103 serves the exact Fastpath candidate via `alerta.fastpath:create_app()`. Set `AUTH_REQUIRED=True`, `ALLOW_READONLY=False`, `DEBUG=False`, the same plugin settings and the same lab signing secret on all three. Keep `Development` in the allowed environments. Use the worker count and resource limits recorded for the trial. The runner starts only HTTP clients. [Upstream source identity](../docs/provenance.md)

## Run and interpret a trial

From the checkout, use the private key file created for the template and specify all three ports. Add `--api-prefix /api` if every API is mounted there. Each repetition requires freshly restored clones, the same index treatments and the same warm-up policy. Rotate the first arm over at least three repetitions using `--first stock`, `--first tuned` and `--first candidate`.

```bash
python3 bench/duplicate_ingest.py --disposable --key-file "$bench_dir/ingest.key" \
  --stock-port 8101 --tuned-port 8102 --candidate-port 8103 \
  --clients 8 --warmup 5 --duplicates 96 --seconds 60 --first stock \
  > "$bench_dir/8-clients-stock-first.json"
```

The example issues one seed and five warm-up duplicates per client, then distributes 96 measured duplicates across eight clients. On success, each arm must expose eight rows and 136 duplicates. Each invocation generates fresh resource names and receive IDs, and every arm replays identical request bytes. Each request opens a new HTTP connection. All clients share the cloned API key, so authentication and key-usage writes contribute to the timing. Match client count, request shape, warm-up, auth, connection policy and DB size before comparing results.

- Before seeding, the filtered alert list must be empty for each resource. Every seed and duplicate must return HTTP 201 with Alerta status `ok`, the expected alert fields, original alert ID, current receive ID, exact duplicate counter and repeat flag.
- After timing stops, the filtered list must return exactly one matching row per client, and a second GET by the original ID must agree. Both check the final count and last receive ID. These are API-visible persistence checks. Crash durability and replica failover require separate runs.
- The JSON records execution order, client count, attempted/accepted/failed measured requests, measured error rate, HTTP status counts over all phases, and final persisted totals. An error stops that client's phase, and any failed phase invalidates the arm. An interrupted worker reports unknown progress as `null`. Each arm has a 120-second maximum time budget and at most 500 measured posts, eight seeds and 200 warm-up posts. A server can still finish a request already in flight at client timeout.
- Passing arms report measured wall-clock requests/s and nearest-rank p50/p95/p99/max latency in milliseconds. Latency spans connection setup through response-body decoding. Throughput includes client-side response checks. Seed, warm-up and readback are outside both measures.
- An exit code of 0 means all three arms passed. A failing arm has no accepted timing result. Report each repetition and its errors alongside the control before drawing a speed comparison. Previous experiments used different workloads. [Historical results and qualification criteria](../docs/evaluation.md)

The driver reads its credential exclusively from the explicit owner-only regular file, uses direct loopback connections and closes responses to redirects. Its JSON includes aggregate measurements and benchmark-generated error codes. Keep the databases, key file and service logs inside the disposable lab.

For offline checks from the checkout, run `python3 -m unittest discover -s fastpath_tests -p test_bench.py`.

## Compare native pooling, PgBouncer and direct connections

Run the four-arm HTTP comparison as an unprivileged user on a dedicated Linux lab host. Install the Fastpath wheel in the active virtual environment, install PostgreSQL server and client tools, and put `pgbouncer` on PATH. The checkout needs the baseline Git object `317457e5d530a49e02811e50101fc9eb5123ed30`. Set `FASTPATH_PG_BINDIR` if `pg_config --bindir` points to a different server installation.

```bash
.venv/bin/python bench/pool_matrix.py --disposable-local \
  --rows 100000 --repetitions 4 --reads 64 --writes 128 > matrix.json
```

The harness creates its own PostgreSQL cluster and expiring API key. Each arm gets a fresh clone of the same analyzed seed, an ID-prefix index, one Gunicorn process with eight threads, eight clients and the same alert plugin configuration. One arm loads the original Fastpath source at the pinned commit with direct connections. The three candidate arms use direct connections, transaction-mode PgBouncer capped at eight database connections, or a native pool of eight. Every worker checks its imported source. PostgreSQL and PgBouncer listen on private local sockets. HTTP stays on loopback.

Each rotation changes which arm runs first. Read cases cover exact ID, whole-table count, the first sorted page and a selective three-term search. Write cases cover fresh alerts, duplicates, changed-severity correlations and operator acknowledgements. The driver verifies IDs, ordering and distributions on reads, validates write responses and queries PostgreSQL independently for persisted state. Warm-up requests are excluded from latency and throughput. The PostgreSQL session counter is an observed delta and includes verification traffic. Use end-to-end throughput and tail latency to make the pooling decision. A single host cannot supply evidence about a WAN partition, a production plugin or a different database connection budget.

Add `--index-trial` on a server with `pg_trgm` available to compare the seed indexes, a covering timestamp index, a severity trigram index and their combination. Each treatment gets a distinct clone. The report includes query plans, measured execution time and buffers, ordered IDs, bucket counts, index storage and WAL for a 256-row update. These SQL measurements supplement the HTTP results. They apply no migration to a deployed database.

## Sustained operator shift

The shift driver measures two independent desks and one ingest client on a private PostgreSQL cluster with one four-thread Gunicorn worker and a four-connection native pool. It runs under the host's ordinary resource and thermal controls. Each desk alternates an eight-row queue with an eight-row history page. Both use tenant-scoped keys. The east desk has read access. The west desk periodically acknowledges a different, predesignated open alert and reads it back. The ingest client sends an ordinary alert and a generic mapped event per slot, then reads back both receipts. The driver checks every response and reconciles the exact ACK transitions, unchanged controls, latest receipts and duplicate counts against PostgreSQL.

Run a one-minute smoke test from the repository root with the same Python, PostgreSQL and PgBouncer toolchain as the pooling matrix. The cluster uses a private Unix socket and the HTTP listener binds loopback. The shared harness requires the PgBouncer binary. This workload connects directly to PostgreSQL.

```sh
.venv/bin/python bench/operator_shift_soak.py --disposable-local \
  --seconds 60 --journal shift-smoke.jsonl
```

This six-hour example schedules a read per desk every 20 seconds, an ACK every fifteenth west-desk slot and two ingest/readback pairs every two minutes. For eight hours set `--seconds 28800`. The eight-hour configuration schedules at most 4,032 workload HTTP requests. Add `--skip-unchanged-metadata` to measure the opt-in ACK metadata optimization. Compare equivalent shifts separately.

```sh
.venv/bin/python bench/operator_shift_soak.py --disposable-local \
  --seconds 21600 --desk-seconds 20 --intake-seconds 120 --ack-every 15 \
  --checkpoint-seconds 600 --journal shift-six-hours.jsonl
```

Each run requires a new journal path. The driver appends and flushes sanitized JSONL records at the selected interval. Windows include per-flow request latency, observed PostgreSQL backend counts and worker resident memory. P95 uses nearest rank once a flow has 20 observations in that window. The final result includes cumulative latency and worker RSS trend, measured from the first to last sample. A short-run slope can reflect process warmup. Session counts come from periodic PostgreSQL statistics and can lag recent connections. Readiness calls, three scope checks and database verification are outside the workload HTTP budget.

A `complete` record requires the full elapsed window, every scheduled slot, database reconciliation and normal lab shutdown. The clock includes laptop suspension. Missed slots are skipped and a gapped run keeps partial status. Interrupted journals also keep partial status. A minute-long smoke demonstrates functional coverage for that minute. Running the longer comparison requires six or eight hours of actual elapsed time.
