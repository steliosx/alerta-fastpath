# Two sustained desk shifts with stock Alerta and Fastpath

Fastpath completed **403,064 of 403,200 offered operations (99.97%)** across two independent 35-minute runs on a 200,000-alert database. Tuned stock Alerta completed **307,632 (76.30%)** under the identical offer schedule and indexes. Both applications returned the original full alert lists with exact severity and status counts. Every admitted ACK and every sender's final receipt reconciled with PostgreSQL. Both runner orders favored Fastpath, including the five-minute intervals that overlapped routine checkpoints and vacuum. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47069617468).

On the first runner, the time by which 95% of admitted desk acknowledgements were confirmed fell from 418.5 to 13.5 ms. On the reversed runner it fell from 407.1 to 24.8 ms. List p95 fell from 220.4 to 39.9 ms and from 210.4 to 49.0 ms. The reversed Fastpath run missed 136 offers, including 25 ACK slots, and its confirmed-ACK p99 reached 84.5 ms. This leaves a concrete recovery target for deployments where every desk deadline must be met. Both runners capped offered work at 96 operations/s, so the study cannot determine either package's saturation throughput.

The public rehearsal qualified both installed wheels and the two distinct count statement patterns before either long job started. Each build completed all 384 rehearsed operations, including 48 confirmed operator actions and 192 sender duplicates. The offline reducer independently verified the SQL target digests and four final sender IDs. [Rehearsal evidence](sustained-2026-12-03/rehearsal/summary.json).

## Completed operations and tails

Each phase had 201,600 scheduled logical operations. P95 and p99 are milliseconds from the scheduled offer to the verified response, conditional on admission. Acknowledgement includes both the mutation and its point read. “Sender” pools the four independent direct-API submitters.

| Runner order | Build | Completed | Missed | Full lists p95 / p99 | Confirmed ACK p95 / p99 | Senders p95 / p99 | All p95 / p99 |
|---|---|---:|---:|---:|---:|---:|---:|
| stock-first | Stock + PgBouncer | 150,218 | 51,382 | 220.4 / 249.3 | 418.5 / 453.1 | 169.7 / 198.7 | 259.0 / 381.9 |
| stock-first | Fastpath native | 201,600 | 0 | 39.9 / 47.4 | 13.5 / 18.8 | 4.0 / 6.1 | 31.3 / 40.8 |
| fastpath-first | Fastpath native | 201,464 | 136 | 49.0 / 57.6 | 24.8 / 84.5 | 10.0 / 36.8 | 38.2 / 53.2 |
| fastpath-first | Stock + PgBouncer | 157,414 | 44,186 | 210.4 / 242.6 | 407.1 / 449.4 | 146.3 / 180.8 | 251.3 / 369.8 |

## Five-minute intervals

Each cell is **completed / missed** out of 28,800 offered operations. The resource samples closest to interval boundaries can differ from the workload clock by a few seconds. Every individual lane, with both offer-to-result and service p50/p95/p99, is available in the summary files.

| Window (minutes) | Stock-first runner, stock | Stock-first runner, Fastpath | Fastpath-first runner, Fastpath | Fastpath-first runner, stock |
|---|---:|---:|---:|---:|
| 0–5 | 21,697 / 7,103 | 28,800 / 0 | 28,792 / 8 | 23,053 / 5,747 |
| 5–10 | 21,346 / 7,454 | 28,800 / 0 | 28,800 / 0 | 22,295 / 6,505 |
| 10–15 | 21,339 / 7,461 | 28,800 / 0 | 28,740 / 60 | 22,140 / 6,660 |
| 15–20 | 21,529 / 7,271 | 28,800 / 0 | 28,757 / 43 | 23,217 / 5,583 |
| 20–25 | 21,088 / 7,712 | 28,800 / 0 | 28,797 / 3 | 22,252 / 6,548 |
| 25–30 | 21,497 / 7,303 | 28,800 / 0 | 28,800 / 0 | 22,376 / 6,424 |
| 30–35 | 21,722 / 7,078 | 28,800 / 0 | 28,778 / 22 | 22,081 / 6,719 |

## Database and process costs

WAL totals use differences in PostgreSQL insert positions. Checkpoint data lists completed timed and requested checkpoints, followed by 8 KiB buffers written. Autovacuum counts are for the alerts table. Proportional memory is summed for the two workers in MiB. Peak backend count is a five-second sample.

| Runner order | Build | WAL MiB | Timed / requested / buffers | Alert autovacuum / autoanalyze | Peak estimated dead tuples | Worker PSS start / peak / end MiB | App backends peak | Active parallel peak |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| stock-first | Stock + PgBouncer | 378.8 | 7 / 0 / 5,205 | 2 / 11 | 41,903 | 94.0 / 99.5 / 99.5 | 8 | 6 |
| stock-first | Fastpath native | 669.9 | 7 / 0 / 509 | 3 / 8 | 43,868 | 94.4 / 99.8 / 99.8 | 8 | 4 |
| fastpath-first | Fastpath native | 670.0 | 7 / 0 / 1,093 | 3 / 8 | 43,202 | 94.0 / 99.8 / 99.8 | 8 | 4 |
| fastpath-first | Stock + PgBouncer | 391.8 | 7 / 0 / 4,922 | 2 / 11 | 43,220 | 94.0 / 99.4 / 99.4 | 8 | 6 |

All four phases sampled at most eight application backends. Total two-worker process CPU ranged from 1,366–1,377 seconds on stock and 555–619 seconds on Fastpath. PostgreSQL and the load generator have separate CPU costs. The two stock phases together confirmed 14,071 ACKs, compared with 50,375 for Fastpath. Fastpath also confirmed more sender duplicates. These different mixes of completed work qualify the higher Fastpath WAL totals. For an async standby, provision against the absolute generation rate at the workload the primary actually serves. The raw intervals contain the measured LSN positions and checkpoint traffic.

Each phase recorded seven timed checkpoints. The application had an immediate setup checkpoint before measurement, so an early stats publication can include its completion. Actual alert autovacuum ran two times per stock phase and three times per Fastpath phase. Both orders showed stable end-of-run proportional worker memory around 99–100 MiB combined. The last five-minute window completed 21,722 and 22,081 stock operations, and 28,800 and 28,778 Fastpath operations. PostgreSQL maintenance and misses can co-occur here. A claim that checkpoint or autovacuum caused a particular desk delay would require a controlled follow-up.

## Reconciled evidence

| Runner order | Build | Unique ACKs | Duplicate receipts | Count signature and calls | Raw gzip SHA-256 |
|---|---|---:|---:|---|---|
| [stock-first](sustained-2026-12-03/stock-first/summary.json) | Stock + PgBouncer | 6,881 | 95,126 | stock_severity 34,924, stock_status 34,924 | [`297fd4ee767ad65fb137d5647aa50dbba50931a2825e3788cbf10d47cffc483d`](sustained-2026-12-03/stock-first/stock_pgb.json.gz) |
| [stock-first](sustained-2026-12-03/stock-first/summary.json) | Fastpath native | 25,200 | 100,800 | paired 50,400 | [`6fcf73cd35649269d163b0be519f0ce6d5d529ab1b1237b54ee3c1f852eb9c82`](sustained-2026-12-03/stock-first/fastpath_native.json.gz) |
| [fastpath-first](sustained-2026-12-03/fastpath-first/summary.json) | Fastpath native | 25,175 | 100,738 | paired 50,361 | [`81fbc1f201ef163020a0383745e8a16b43393ff3efbd1ae3a895fb3a68c3e2c1`](sustained-2026-12-03/fastpath-first/fastpath_native.json.gz) |
| [fastpath-first](sustained-2026-12-03/fastpath-first/summary.json) | Stock + PgBouncer | 7,190 | 98,611 | stock_severity 37,551, stock_status 37,551 | [`dacf1141dc70602d50d5957dc0b563bb7ec0ff79878d61b089acb7ec3a176793`](sustained-2026-12-03/fastpath-first/stock_pgb.json.gz) |

Both independent builders produced identical wheel hashes. Stock Alerta 9.1.0 SHA-256 was `0b861204aa7d39d1db2d2f12397c3fbf52bb07e76b5b6596c767126a31eed2d6`. Fastpath 9.1.0+fastpath.1 was `7425846a9bef555cf506d7b53f5d853ac88c317a323ce2ef346d67d87c7dabe1`. [Stock source](https://github.com/steliosx/alerta-fastpath/tree/ed6795f5515b4aee264535214e05400fa332f0e1) · [Fastpath pilot source](https://github.com/steliosx/alerta-fastpath/tree/51730b84031ffa70b50823f72899da8632665638) · [Exact hosted workflow and driver](https://github.com/steliosx/alerta-fastpath/tree/afadb9656320d91af42bd93aac41d1b4ba65e109).

## Workload and interpretation

Each public Ubuntu 24.04 runner ran both applications, one at a time. The other runner reversed their order. Each phase started from a clean copy of the same 200,000-row database and ran for 35 continuous minutes. Eight independent lanes offered a total of 96 operations/s on a fixed clock. A lane allowed one outstanding operation. If the previous call occupied a new slot long enough to exhaust its 83.3 ms admission window, that offer was counted as missed. The latency percentiles describe completed operations. See the missed counts when interpreting those tails. The clock includes admission delay and the writer's readback time. The two workloads do not overlap on either runner.

Both applications served the original authenticated `GET /alerts?page-size=10&sort-by=lastReceiveTime`. The east and west requests had to show their expected newest ten IDs in order, page count, totals and both label distributions, with 100,000 east rows and 50,000 west rows. A third desk lane read individual east alerts. A fourth used a different operator target for every offered ACK slot, including skipped slots, then confirmed each submitted ACK by scoped HTTP GET. The four other lanes used `POST /alert` to maintain four separate sender parents, verifying the unique input receipt ID, counter, parent, tenant and repeat flag in every accepted response. These are direct API submissions supported by both applications. The [receiver study](https://github.com/steliosx/alerta-fastpath/pull/48) separately measures actual Zabbix and generic mapped webhooks.

At the end of each phase, a SQL query had to find exactly the acknowledged targets, each with one matching ACK history entry. For all sender parents, SQL had to match the aggregate submitted count and each final receipt. The reducer independently reconstructs the ACK IDs from the acknowledged time slots and the deterministic fixture, compares their digest with the SQL output, and derives all four expected final receiver IDs. A foreign-tenant point read returned 404 in each phase. The entire count traffic was verified against pg_stat_statements. Stock used one severity and one status count for every list, and Fastpath used one grouped-pair query for every list. Both returned the full payload contract.

Both setups used two Gunicorn workers with four threads each, the same five built-in plugin chain and identical database indexes. Alongside the original schema were an ID pattern index, a customer/time/ID queue index, a covering customer/status/severity index including receipt time, and a global receipt time/ID index. Stock connected via PgBouncer in transaction mode with a global cap of eight application backends. Fastpath used four native database connections per process and opted into paired counts. PostgreSQL 16 ran locally to each application; the harness chose 32 MiB shared buffers and a process affinity exposing four CPUs. The source summary stores that buffer setting as 4,096 units of 8 KiB. Durability and autovacuum were enabled, the checkpoint interval was five minutes, the completion target was 0.9 and max WAL size was 1 GiB.

Five-second samples recorded application sessions and parallel workers, Gunicorn worker proportional memory, its aggregate process CPU, WAL, checkpoint page writes, and autovacuum/autoanalyze counters on `alerts`. The monitoring connection is excluded from the sampled application-backend count. The new-session counter includes observer commands. Five-minute resource deltas use the nearest sample at either end. A completed checkpoint can span an interval boundary. Dead tuples are PostgreSQL estimates. These measurements identify overlap with performance shifts and cannot isolate causality. The evidence does not cover WAN, replication, commercial provider software or custom Python plugins. Each distribution is conditional on the installed versions, worker budget, data skew and fixed offered load.

## Reproduce

On a disposable Linux host, install Python 3.12, the PostgreSQL 16 binaries including pg_stat_statements, and PgBouncer. Use a full Git checkout containing both pinned source revisions and run as an unprivileged user. The harness creates a private PostgreSQL cluster. Pick one order per host.

```bash
rig=$(mktemp -d)
bash bench/stock_shift/build.sh "$rig"
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/16/bin
"$rig/fastpath/venv/bin/python" -I bench/stock_shift/sustained.py \
    --disposable-local --rig "$rig" --order stock-first --output ./stock-first
python bench/stock_shift/audit_sustained.py ./stock-first
```

Use `--order fastpath-first` to reverse and a new output directory for each run. Add `--smoke` for a 4,000-row, 12-second functional rehearsal. The public driver stops on a receipt, distribution, admission, or database-budget discrepancy. Its full jobs have a 90-minute deadline. No timing loop or database persists beyond the job.
