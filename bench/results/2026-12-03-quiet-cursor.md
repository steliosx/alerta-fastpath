# Does deferring the operator continuation help a quiet desk?

The built-in operator window reads ten visible alerts and one lookahead row. If the current projection matches the submitted snapshot, the server returns an empty HTTP 204. With an eleventh row, the control also signs a fresh continuation that it subsequently discards. The experiment defers this signature until a response actually carries the continuation. It keeps the database read, authentication, site JSON fingerprints, scope checks and lookahead comparison in every refresh.

## Results

Keep the current implementation for now. On a quiet queue with a next page, deferring the signature saved 0.085–0.091 ms of worker CPU per refresh and 0.05–0.07 ms at HTTP p50. All four matched blocks favored deferral in these two cases. The full and changed-window controls showed little consistent difference. At the default one refresh per five seconds, even 1,000 continuously visible, completely quiet desks with a next page would save about 0.018 CPU core at the observed per-request difference. This sizing calculation assumes this wheel, identity provider, query and nearly all refreshes ending in 204.

| Window | Worker CPU ms/refresh, control → deferred | Median paired CPU difference (four-block range) | HTTP p50 ms, control → deferred | HTTP p95 ms, control → deferred |
|---|---:|---:|---:|---:|
| Quiet, 0 rows | 2.591 → 2.572 | −1.0% (−2.0 to +1.0%) | 2.24 → 2.24 | 2.62 → 2.64 |
| Quiet, 1 row | 2.591 → 2.591 | −0.5% (−1.0 to +2.0%) | 2.25 → 2.26 | 2.64 → 2.73 |
| Quiet, 10 rows | 2.747 → 2.702 | −1.9% (−3.7 to +1.0%) | 2.40 → 2.39 | 2.83 → 2.75 |
| Quiet, 11 rows | 2.780 → 2.689 | −2.8% (−6.4 to −1.0%) | 2.45 → 2.38 | 2.85 → 2.71 |
| Quiet, 35 rows | 2.780 → 2.695 | −3.3% (−4.7 to −0.9%) | 2.44 → 2.39 | 2.85 → 2.83 |
| Full, 35 rows | 2.826 → 2.832 | +0.9% (−1.8 to +0.9%) | 2.49 → 2.50 | 2.86 → 2.88 |
| One changed row, 35 rows | 2.871 → 2.852 | −0.9% (−2.7 to +1.8%) | 2.53 → 2.51 | 2.93 → 2.83 |

All 21,504 scheduled requests received the expected response. Maximum per-cell p99 dispatch lag was 0.103 ms. Each block delivered the same number of requests, so throughput reflects the fixed offered rate. The runner exposed four CPUs, PostgreSQL was 18.7, and the process counters have 10 ms resolution per cell. [Hosted job](https://github.com/steliosx/alerta-fastpath/actions/runs/47061446446) · [Raw durations, offer counts, CPU and wheel digests](2026-12-03-quiet-cursor.json.gz)

## Trial

A standard public Ubuntu 24.04 x64 runner built independent wheels from control `981e7fe3a5019eed14af5e8c56e6bf3b564c996e` and candidate `d844fee81aab2ead7e848c524165072fc8b852e8`. Each used the same hash-locked packages. Each arm had two Gunicorn workers, two threads per worker and native PostgreSQL pooling. The workers shared one disposable writer. The database had 100,000 unrelated alerts, the same customer/time/ID index and scoped populations of 0, 1, 10, 11 and 35 alerts. The fixture used 32 distinct, verified bearer principals and real loopback HTTP. All data and credentials were synthetic.

Each desk offered 12 requests 320 ms apart, staggered by 10 ms between desks, for a combined 100 requests/s. Four paired blocks varied the order of workloads and wheels. Only one arm received timed traffic at a time. Each arm received 1,536 offers per case. The full case sends an initial window. The delta case replays each desk’s valid prior snapshot after a committed status change on the writer. Each reply must contain exactly the changed alert. Quiet cases must return a 204 and zero body bytes. The 320 ms schedule deliberately concentrates traffic compared with the console’s five-second default. The browser, network loss, TLS and API-key database verification are outside this measurement.

Worker CPU comes from both Gunicorn process counters before and after each cell, including all their threads and excluding the load generator and PostgreSQL. This is a per-receipt CPU estimate at the host tick resolution. HTTP latency includes sending and reading the response on loopback. Its tail can move with client scheduling and worker wakeup. Paired ranges describe these four blocks on one runner.

## Correctness

A separate untimed worker installed a custom Flask JSON provider which changes every row fingerprint. The driver independently computed the expected fingerprints, verified one queue read per authorized refresh (also on 204), and checked that an unchanged large window signed one continuation on the control and zero on the candidate. On a full or changed large window both arms still signed one. Changing the lookahead alone updated `more` and issued a new continuation without resending ten unchanged rows.

The driver passed signed snapshots and continuations between the installed versions, decoded their payloads and checked the canonical cutoff, final visible row and next-page membership. It verified resets on stale, malformed, different-login, changed-tenant, changed-filter and changed-scope snapshots, and rejected a different login or tenant on GET continuation replay. It verified inherited read access under `write:alerts` and zero queue reads on unauthenticated or heartbeat-only requests. Existing site `queue_page` overrides still provide the full page and continuation. Wall-clock cutoffs and signed token bytes can differ between requests.

## Reproduce

Use the manual workflow on the benchmark branch, or use a disposable machine running Python 3.12 and PostgreSQL 18 server utilities. Set `FASTPATH_PG_BINDIR` to the PostgreSQL binary directory, run `bash bench/quiet_cursor/run.sh /tmp/quiet.json`, then `python bench/quiet_cursor/summarize.py /tmp/quiet.json`. The driver installs the pinned Gunicorn wheel, creates its own short-lived database and binds its servers only to loopback. The results file includes every timed HTTP duration and dispatch delay, grouped by desk, plus offers, returned bytes, CPU and wheel hashes. It omits signed tokens.
