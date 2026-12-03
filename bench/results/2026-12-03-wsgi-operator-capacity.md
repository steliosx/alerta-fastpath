# Gunicorn or uWSGI for eight Fastpath desks?

**Two processes with four threads used 94–97 MiB of worker memory and handled quiet desks as well as eight single-threaded processes using 331–341 MiB.** Eight quiet tabs completed all 3,072 offers at an aggregate 96 refreshes/s across four configurations. With four broad and four quiet tabs at that same offered rate, only 630 of 1,536 broad refreshes could start and finish. Changing WSGI server or process count had little effect on that limit. [Hosted comparison](https://github.com/steliosx/alerta-fastpath/actions/runs/47097037186)

## What an operator saw

Each tab offered 24 refreshes and kept at most one request in flight. Two hosted runners visited each server configuration twice in opposite orders. At each rate, each tenant in the mixed workload contributed 384 offers per configuration across the four visits. A busy tab skipped its next offered refresh and kept the previous request running.

| WSGI configuration | Worker PSS after load | Mixed 96/s, broad desk completions | Mixed 96/s, quiet desk completions | Quiet-only 96/s, completions |
| --- | ---: | ---: | ---: | ---: |
| Gunicorn gthread, 2 processes × 4 threads | 94.0–95.4 MiB | 155 / 384 | 383 / 384 | 768 / 768 |
| Gunicorn sync, 8 processes × 1 thread | 331.5–331.7 MiB | 158 / 384 | 384 / 384 | 768 / 768 |
| uWSGI, 2 processes × 4 threads | 95.5–97.0 MiB | 158 / 384 | 384 / 384 | 768 / 768 |
| uWSGI, 8 processes × 1 thread | 340.7–340.9 MiB | 159 / 384 | 384 / 384 | 768 / 768 |

At mixed 32 refreshes/s, 1,522 of 1,536 broad offers completed and all 1,536 quiet offers completed. For a quiet-only desk at 32/s, 3,067 of 3,072 completed. All five skips in that last group occurred during one eight-process Gunicorn visit. Across the study there were **11,362 successful full HTTP responses, 926 busy-tab skips and zero failed dispatched requests**.

The table below gives ranges of per-visit p95 latency from the scheduled offer through receipt of the response. Skipped refreshes are counted above. At mixed 96/s a broad tab was offered a refresh every 83.3 ms. Its completed requests frequently lasted longer than that interval.

| Traffic and tenant | Forward runner, p95 across visits and modes | Reverse runner, p95 across visits and modes |
| --- | ---: | ---: |
| Eight quiet tabs, 96/s | 7–8 ms | 4–10 ms |
| Mixed 96/s, quiet tenant | 22–30 ms | 14–24 ms |
| Mixed 96/s, broad tenant | 256–289 ms | 121–126 ms |
| Mixed 32/s, broad tenant | 231–248 ms | 118–124 ms |

On the forward runner each configuration completed 29–32 of the 96 broad offers per mixed 96/s visit. On the reverse runner every configuration completed 48. The average database execution time **across the requests that completed** in the mixed high-rate cell was 58–62 ms on the forward runner and 36–37 ms on the reverse runner. Differences in each runner's completed mix affect that average. Neither order establishes a general server speed ranking.

## How to choose

If site customizations work with threads, start with the existing server and two processes × four threads when memory is the constraint. This held eight WSGI handler slots and eight native application pool slots in either process layout. Eight separate processes can still suit extensions that require process isolation; verify their higher memory use on your installation.

For frequently refreshed broad desks, first measure how many scheduled refreshes actually complete. These full first pages counted 600,000 matching rows for the broad tenant and 10,000 for the quiet tenant. Increasing worker processes from two to eight produced at most four additional broad completions out of 384 in this trial. A test with your normal filters, refresh cadence and mix of tenants is more informative than comparing successful response times alone.

Worker memory here is **proportional set size (PSS)** summed over application workers after warm-up and again after four load cells. It apportions shared pages across processes. RSS, peak memory, WSGI master, PostgreSQL and operating-system memory were outside the recorded measurements. The test used host-local HTTP and a direct native PostgreSQL pool. TLS, proxying, PgBouncer, network latency, site-specific plugins, writes and failover require separate measurements.

## How the results were verified

The two jobs used PostgreSQL 18.7, Gunicorn 27.0.1 and uWSGI 2.0.31, with the same installed pilot wheel, SQL plan flags, worker budget and no PostgreSQL parallel query workers. At startup each worker wrote a manifest with its PID, installed wheel hash, effective native pool capacity, seven-second statement timeout and both count/first-page flags. The harness checked every worker manifest before collecting that mode's results. The original HTTP body and process `smaps` are not included in the archive.

The disposable fixture held one million alerts across three tenants. Each authenticated ten-row page used a full or earlier UTC cutoff. Direct SQL supplied the expected ordered IDs, scoped totals, severities and status distributions. The earlier cutoff reduced large and quiet totals to 599,990 and 9,999 respectively. The four complete-response digests matched the independently retained concurrent-page study. For all 64 load cells, the number of completed requests equaled the number of paired, combined-page statements reported by `pg_stat_statements`. Both jobs recorded zero temporary blocks written and zero planned or launched parallel workers for those statements. [Fixture source](https://github.com/steliosx/alerta-fastpath/blob/8ef3d522b4932015a38b2aa5dc9ac9e7eb878c8d/bench/wsgi_desk/run.py) · [Previous independent response reference](2026-12-03-concurrent-full-pages.md)

The stdlib auditor reconstructs the top 100 fixture IDs per tenant, checks every tab/wave timestamp, verifies the previous request was still pending at each skipped offer, checks all accepted digests and byte counts, and reconciles the SQL, durations and worker PSS/CPU readings. Run it from the repository root.

```sh
python3 bench/wsgi_desk/audit.py \
  bench/results/2026-12-03-wsgi-desk-forward.json.gz \
  bench/results/2026-12-03-wsgi-desk-reverse.json.gz
```

| Original compressed job evidence | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward order](2026-12-03-wsgi-desk-forward.json.gz) | 133,623 | `0d4e87fa1a0d9a521fdfda82d0b3e08c7a0b23b917ac1f82ab35999ea6046f84` |
| [Reverse order](2026-12-03-wsgi-desk-reverse.json.gz) | 132,387 | `dfee7bcf89fa17b1b8fc320cdc0664008331ccb4d70553b4d00b3e849d340bdf` |
