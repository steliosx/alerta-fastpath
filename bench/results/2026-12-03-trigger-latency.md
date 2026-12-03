# Commit latency of the severity-count trigger

On the laptop’s disk-backed PostgreSQL 18.6 cluster, the default synchronous commit took about 17 ms at the median, both with and without the severity-count trigger. Turning synchronous commit off for measurement exposed about 0.055–0.064 ms of extra median time per write. Under normal durable settings this small fixture showed no median penalty distinguishable above flush latency. Both commit modes generated about 17% more WAL per block with the trigger.

| Commit mode | Receipt | Plain p50 | Counted p50 | Plain p95 | Counted p95 |
| --- | --- | ---: | ---: | ---: | ---: |
| Synchronous | Duplicate | 17.494 ms | 17.419 ms | 28.078 ms | 26.773 ms |
| Synchronous | History append | 17.487 ms | 17.322 ms | 30.173 ms | 26.493 ms |
| Asynchronous | Duplicate | 0.135 ms | 0.190 ms | 0.177 ms | 0.242 ms |
| Asynchronous | History append | 0.197 ms | 0.261 ms | 0.258 ms | 0.337 ms |

Each cell is the median of six per-arm percentiles. PostgreSQL and pgbench both reported 18.6, and the cluster reported Btrfs. The laptop also hosted a separate low-rate desk shift and finite functional tests. Each of the 24 fresh database clones received four clients × 250 single-statement transactions on a 1,000-alert seed. Each counted clone passed an independent relational recount. The plain and counted pairs produced the same append totals within each commit mode. The median synchronous block wrote 1,152,784 bytes without the trigger and 1,353,472 bytes with it.

These SQL transactions exercise the duplicate and append statements used by the summary experiment. The timings exclude HTTP, ongoing reads in the measured cluster, network replication and a production backup or checkpoint schedule. Use the expected fraction of append vs duplicate receives, measured read gains, WAL bandwidth and durable write latency together when selecting a summary implementation.

Run on an empty, private cluster directory on real storage. The benchmark owns its cluster and removes it at exit.

```sh
python -B bench/summary_write_trial.py --disposable-local --rows 1000 \
  --clients 4 --transactions 250 --repetitions 3
```

The exact input was `1fc6a81829096230f487492388ea7afb777264b2`. [Source and trial design](https://github.com/steliosx/alerta-fastpath/pull/17) · [All 24 arms](2026-12-03-trigger-latency-laptop.json)
