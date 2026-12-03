# Gunicorn worker budgets for eight duplicate senders

For eight busy authenticated sender streams on the tested four-CPU host, **start Fastpath at four Gunicorn processes × two threads, with two native PostgreSQL slots per process**. This layout had the highest throughput and lowest p95 and p99 for both credential arrangements. Eight processes almost doubled worker memory, consumed more CPU per receipt and completed fewer writes. For stock Alerta with direct PostgreSQL connections, two processes × four threads gave the highest aggregate throughput with either key arrangement.

## Fastpath with native pooling

Each pair in the table is **individual keys / one shared key**. Every layout had eight request slots and eight total native pool slots. Rates combine reconciled counts and elapsed time across two 24-second repetitions. Latency quantiles use the individual requests from both repetitions. CPU includes user and system time across the observed Gunicorn workers. PSS is proportional set size summed across those workers, measured at the end of each run and averaged.

| Processes × threads | Receipts/s | HTTP p95, ms | HTTP p99, ms | Worker CPU cores used | Worker CPU ms/receipt | Worker PSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 × 8 | 259 / 261 | 41.4 / 40.6 | 46.8 / 46.8 | 1.26 / 1.26 | 4.87 / 4.83 | 57 / 57 |
| 2 × 4 | 395 / 406 | 29.3 / 28.2 | 34.8 / 32.6 | 1.99 / 1.97 | 5.03 / 4.86 | 99 / 99 |
| **4 × 2** | **558 / 526** | **23.4 / 25.0** | **28.7 / 30.6** | 2.33 / 2.31 | **4.18 / 4.39** | **181 / 181** |
| 8 × 1 | 537 / 495 | 27.6 / 30.8 | 35.2 / 39.6 | 2.40 / 2.43 | 4.47 / 4.91 | 341 / 341 |

At four processes, individual-key repetitions completed 540 and 576 receipts/s. Shared-key repetitions completed 538 and 514/s. Four processes beat eight in all four matched comparisons. If memory is tight, two processes reduced the worker footprint by about 82 MiB from the four-process layout while sustaining 395–406 receipts/s in this fixture. The shared-key test measures credential contention. It does not justify sharing credentials between sites or independent senders.

For a comparable Fastpath node, try Gunicorn `--worker-class gthread --workers 4 --threads 2` and `FASTPATH_POOL_SIZE=2`. This permits eight native database sessions per running application instance. Multiply by the number of live application instances and add capacity for auxiliary processes, monitoring, administrative access and failover. Compare this layout with two × four under the intended request mix before adopting it.

## Stock Alerta control

| Processes × threads | Receipts/s, individual / shared | HTTP p95, ms | HTTP p99, ms | Worker CPU ms/receipt | Worker PSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 × 8 | 126 / 122 | 82.8 / 85.5 | 93.3 / 98.1 | 14.16 / 14.42 | 56 / 56 |
| **2 × 4** | **137 / 143** | **81.4 / 78.1** | **94.4 / 89.0** | 14.02 / 13.80 | **98 / 98** |
| 4 × 2 | 136 / 141 | 97.7 / 93.2 | 113.4 / 110.1 | 14.07 / 13.69 | 178 / 178 |
| 8 × 1 | 134 / 125 | 124.3 / 136.3 | 156.6 / 169.3 | 13.70 / 14.19 | 335 / 335 |

The stock individual-key p99 was slightly lower with one process (93.3 vs 94.4 ms). Its two-process throughput was about 9% higher. The Fastpath arm also used its native pool and an ID-pattern index, while the stock arm used the stock schema and direct connections. Comparing layouts within each arm isolates the change in process/thread counts under that arm’s settings.

## Evidence and limits

The full run exercised 32 cells on a 100,000-alert PostgreSQL 16.16 fixture and reconciled **216,245** timed receipts. The 1,000-alert smoke covered 16 cells and reconciled **9,205**. Eight authenticated, closed-loop HTTP clients each maintained one distinct parent alert. Every HTTP response had to contain the expected tenant, parent, duplicate sequence and receipt. Independent SQL reconciliation checked every stream’s final count and last receipt. Two repetitions reversed layout order and key-mode order.

Each real worker reported its PID after loading the installed application. The harness checked for worker replacement and measured CPU from each PID’s `/proc/PID/stat` counters and PSS from `smaps_rollup`. All 120 process intervals in the full run recorded positive CPU. Four affinity CPUs were visible. Neither of the two visible cgroup CPU controls applied a finite quota. PSS is an end-of-run sample, and CPU and memory figures exclude the Gunicorn master, PostgreSQL and the HTTP driver. The trial did not record per-worker request counts or peak system memory.

These rates measure eight duplicate streams against separate hot rows, with five built-in plugins enabled and forwarding destinations empty. The test did not mix operator reads or ACKs into the sender run, exercise a single contended alert, use PgBouncer, or simulate site failover. A fixed external arrival rate can expose queueing that this closed-loop workload does not measure.

Tested source revisions were stock `ed6795f5515b4aee264535214e05400fa332f0e1`, Fastpath `ee0a36cfec03187bd0c9863d9de663c9b92561b7` and harness `902e1b3124a0e41794b2667469b595662ffcf074`. To recompute the table and check every receipt count, time quantile and process sample, run `python3 bench/stock_shift/summarize_workers.py bench/results/2026-12-03-worker-budgets-full.json.gz`. The manual workflow on the pinned harness runs the smoke first and the full panel when its `full` input is enabled.

[Hosted job](https://github.com/steliosx/alerta-fastpath/actions/runs/47056211877) · [Exact harness](https://github.com/steliosx/alerta-fastpath/tree/902e1b3124a0e41794b2667469b595662ffcf074/bench/stock_shift) · [Full raw receipts and process samples](2026-12-03-worker-budgets-full.json.gz) · [Smoke raw evidence](2026-12-03-worker-budgets-smoke.json.gz) · [Performance tracker #3](https://github.com/steliosx/alerta-fastpath/issues/3)
