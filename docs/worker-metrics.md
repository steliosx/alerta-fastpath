# Worker timers and monitoring

Three independent Fastpath settings control these experiments. Their defaults retain per-request timer persistence and the existing management endpoints.

| Setting | Default | Behavior when enabled |
| --- | --- | --- |
| `FASTPATH_TIMER_BATCH_SIZE` | `1` | From 2 to 4096, each Flask worker accumulates samples per decorated route timer. It sends one additive PostgreSQL update per full batch. An authenticated management scrape flushes the worker handling that request. Direct `Timer.stop_timer()` calls continue to persist immediately. |
| `FASTPATH_MONITOR_SNAPSHOT` | `false` | Each authenticated JSON status or Prometheus request reads persisted counters and timers and counts all alerts in a single PostgreSQL statement snapshot. It produces the total gauge in the response without updating the legacy stored gauge. Direct consumers of that stored row should keep legacy mode or query the live total themselves. |
| `FASTPATH_POOL_TIMING` | `false` | Emits INFO events to `alerta.postgres.timing` for capacity wait/timeout, connect, writer-role check, session setup, reset and application SQL execution. The logger receives stage names and durations only. Hook timing uses the separate `FASTPATH_HOOK_TIMING` setting. |

A batch can remain in memory indefinitely in an idle worker. At rest, a stopped worker can lose up to batch size minus one samples per timer. Abrupt termination can additionally lose in-flight batches. PostgreSQL totals exclude pending samples in every other worker and concurrent uncommitted writes. A scrape flushes the local pending samples it sees before reading the database. An ambiguous commit is never retried. Use size 1 when each completed timed request must persist its measurement immediately. The opt-in applies only to metrics.

The exact snapshot mode executes on every scrape. A committed alert present when the statement begins contributes immediately to the total. API-key checks and usage tracking run per request. Status includes the current process switches. `/management/gtg` continues to query the database on every call. Pool slot and execution timings can overlap across requests. SQL timing covers the driver execute call, including database waits, and excludes result conversion and commit time. Reset runs in the pool executor.

## Reproduce on local PostgreSQL

Run as a non-root user with PostgreSQL server utilities installed and the project dependencies available. Each command creates and removes its own cluster on private Unix sockets. `FASTPATH_PG_BINDIR`, `FASTPATH_PG_SHAREDIR` and `FASTPATH_PG_TMPDIR` can select the binaries, template directory and a short disk-backed temporary directory respectively.

```sh
python -m bench.worker_metrics_trial --output forward.json
python -m bench.worker_metrics_trial --reverse --output reverse.json
```

Two instrumented laptop runs used PostgreSQL 18, four simultaneous Flask clients, 1,000 synthetic alerts and 49 requests per phase. The process group had 70% of one CPU and 600 MiB memory. Each ordering used a fresh cluster. Both management formats observed the first newly committed alert on the next request. Errors or an incorrect durable count invalidate a run.

| Observation | Immediate timers and legacy scrapes | Eight-sample timers and snapshot scrapes |
| --- | ---: | ---: |
| Timer upserts during 49 count requests | 49 | 6 |
| Durable timer samples before / after a local scrape | 49 / 49 | 48 / 49 |
| Application SQL calls for 49 authenticated scrapes | 343 | 147 |
| Scrapes/s, forward / reverse | 28.41 / 54.90 | 68.44 / 113.78 |
| Dashboard count requests/s, forward / reverse | 29.35 / 60.56 | 93.31 / 106.07 |
| Application SQL calls for 49 `gtg` requests | 49 | 49 |

The SQL counts held across both orderings. The timings include synthetic key usage and the laptop's scheduling. Repeat on the target worker count, alert cardinality, traffic mix and storage. Raw results include all stage distributions. [Forward run](../bench/results/2026-12-02-worker-metrics-laptop.json) · [Reverse run](../bench/results/2026-12-02-worker-metrics-reverse-laptop.json)
