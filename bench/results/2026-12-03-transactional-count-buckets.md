# Exact PostgreSQL count buckets under receiver traffic

**Keep the direct aggregate as the default.** Sixteen shards warrant a separate opt-in design for installations whose broad, exact dashboard counts are a measured bottleneck. On this 100k-alert workload they reduced admin count p95 during ingestion from 86.6 to 17.6 ms and increased accepted sender rate from 253 to 316/s. They also increased mixed WAL by 12.9% per committed operation and reduced status-transition throughput from 4,003 to 2,197/s in a separate contention test. A single shared bucket per category made that transition bottleneck substantially worse.

## Observed effects

The table uses the longer hosted run. Throughput and WAL figures are medians of three clone-level values. Latency percentiles pool completed requests across those clones. Each mixed clone committed 2,048 real generic/Zabbix receipts and 2,048 other alert updates. Each hot-write clone committed exactly 1,152 flips. All 18,432 mixed receipts and 4,608 steady duplicate receipts in the longer run were checked.

| Measurement | Direct aggregate, covering index | One shard | 16 shards |
|---|---:|---:|---:|
| Admin count alone, p50 / p95 ms | 31.84 / 39.71 | 2.97 / 4.97 | 3.30 / 4.20 |
| Admin count during ingest, p50 / p95 ms | 72.02 / 86.58 | 11.35 / 18.98 | 11.31 / 17.64 |
| East count during ingest, p50 / p95 ms | 73.28 / 90.69 | 11.89 / 21.11 | 12.17 / 18.61 |
| Joint count during ingest, p50 / p95 ms | 81.06 / 92.63 | 12.03 / 17.73 | 12.24 / 19.88 |
| Missing customer during ingest, p50 / p95 ms | 11.28 / 21.98 | 12.00 / 19.34 | 12.05 / 20.18 |
| Mixed sender receipts/s | 253.4 | 322.3 | 316.4 |
| Mixed sender p95 ms | 26.84 | 19.09 | 19.33 |
| Mixed WAL bytes/committed operation | 1,225 | 1,299 | 1,383 |
| Same-state duplicates alone, receipts/s | 384.7 | 381.4 | 375.7 |
| Same-state duplicates alone, p95 ms | 13.71 | 14.28 | 13.85 |
| Same-state duplicates alone, WAL bytes/receipt | 888 | 910 | 873 |
| Concurrent hot status flips/s | 4,003 | 374 | 2,197 |
| Concurrent hot flip p95 ms | 3.78 | 98.81 | 6.05 |
| Hot flip WAL bytes/commit | 563 | 1,523 | 871 |

Both receiver types used the shipped routes. In each eight-receipt group the first created the alert, five were same-state duplicates, one recovered its severity and one raised it again. Four SQL clients concurrently flipped other alert statuses and transferred individual alerts between east and west. Four authenticated desks independently offered a count every 100 ms until these fixed writer workloads completed. The faster arms consequently served fewer count requests: 195 or 196 per scope across three clones, versus 242 on the direct arm. Sender rates use the time taken by actual receipts. The mixed WAL denominator includes both the sender receipts and the SQL commits, with all concurrent cluster activity inside the LSN interval. The isolated same-state control used four previously established alerts and 512 further receipts per clone. Those receiver-only ranges overlap; this test establishes no intrinsic receiver speedup from a counter trigger.

In the separate hot-flip test, 12 SQL connections updated distinct parents in opposite directions between the same two category values. Each held its transaction open for an explicit 2 ms before committing, modeling work between category mutation and commit. In all three direct cells the observer saw zero lock waiters. It saw at least one waiter in 98.9–99.6% of samples with one shard and 97.9% with 16. Sixteen shards reduced the duration and number of blocked writers despite those frequent sampled waits. This intentionally concentrated case measures a contention boundary. Actual deployments have different tenant skews and transaction lifetimes.

The locked backfill took 100–112 ms for one shard and 103–107 ms for 16. The initial bucket tables and indexes occupied 32 KiB (36 buckets) and 160 KiB (576 buckets). Backfill LSN intervals included 12.80 and 12.94 MB of WAL respectively. A separate equivalent fresh clone that only scanned/grouped the alert table under the same writer lock generated 12.46 MB: nearly all those bytes already appeared in the first reader’s interval. Only approximately 0.34/0.48 MB exceeded that control. These are whole-cluster WAL differences on freshly copied databases.

The independent shorter hosted run reproduced both the broad read improvement and the high-contention penalty. Its direct admin standalone median was 19.3 ms and its 16-shard median was 2.0 ms. Its hot flip p95 was 2.64 ms direct, 93.52 ms unsharded and 4.94 ms with 16 shards. This host-to-host variation is why the table does not combine the runs. [Longer hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47065124779) · [Extended raw evidence](2026-12-03-count-buckets-extended.json.gz) · [Shorter run](https://github.com/steliosx/alerta-fastpath/actions/runs/47063643815) · [Shorter raw evidence](2026-12-03-count-buckets.json.gz)

## What the experiment changes

The trial builds one locked Fastpath wheel from `35767df59ecd38c1d57f2e48ee55a97773fe0cc8`. The ordinary `GET /alerts/count` goes through real authentication, the PostgreSQL visibility query, the normal response formatter and the live auto-refresh switch. A benchmark-only WSGI adapter serves a counter-backed aggregate for the bare route and the two exact built-in predicates (global or customer membership). It falls back for query parameters and other predicates. Neither the alert list’s implicit time cutoff nor explicit dates, arbitrary filters, site backend overrides or alternate authorization policies can be inferred from these counters. The experiment does not qualify those paths for substitution.

A disposable schema stores one count per current customer, severity, status and shard. Triggers apply changes in the same transaction as each alert insert, update or delete; a truncate clears both tables in the same transaction. A trigger condition skips updates whose count dimensions and alert ID are unchanged. Each one-alert move orders its two bucket keys consistently, uses native composite comparisons to preserve SQL NULL, and retains zero-count rows. The 16-shard variant selects the shard by hashing the existing alert ID. It preserves each customer’s complete distributions across all shards. Stock PostgreSQL aggregate SQL remains available on every clone.

## What was checked

The database held 100,000 background alerts and 36 private mutation targets. All variants had the same covering index on customer, status and severity including last receipt time. An update spread through roughly one in thirteen background alerts after vacuum. Warm, physically cloned databases ran on one standard four-CPU GitHub-hosted PostgreSQL 18.7 system. Two actual Gunicorn processes had four threads and a native pool of four each. The admin, east, joint east/west (with a repeated tenant), and empty customer scopes used signed bearer tokens. Generic and Zabbix receivers used the same scoped API key.

The independent SQL check compares both directions of a grouped difference at one MVCC snapshot. It covers typed NULL, empty strings and the literal text “null”, insert, ID change, tenant and category transfers, update, delete, whole-transaction rollback and committed/rolled-back truncation. Six independent connections flipped distinct alert parents in opposite directions during an additional snapshot check. Fresh HTTP responses were verified against new direct counts after each timed phase. During writes each HTTP response had to reconcile both distributions to its total. The missing-scope response always had to be empty. Each receiver reply and final parent receipt were verified against the actual database. Full category/role state was checked again after the writers stopped.

One compatibility issue predates these counters. A store containing a mix of SQL NULL and text severity/status labels returned HTTP 500 with the shipped sorted JSON provider in all three arms. The underlying grouped SQL values agreed. The benchmark preserves this behavior and makes no claim that the legacy response can represent arbitrary SQL NULL and literal “null” keys without ambiguity.

## Operational limits

Installing even this small table requires fencing writers while initially counting every parent. Steady-state storage depends on category and customer churn because zero buckets remain in place. Global ordering covers the two keys of one alert move. Separate statements in the same transaction can still acquire multiple sets of keys in different orders. The benchmark covers single-alert concurrent moves, and does not qualify database-wide bulk jobs, partition attachment, disabled triggers, row-level security, logical replication, failover, restore, or an online backfill. The measurements cover one primary and local WAL. No replica lag was measured.

## Reproduce

Run on a disposable Linux machine using Python 3.12 and PostgreSQL 18 binaries. Set `FASTPATH_PG_BINDIR` to their directory and run `bash bench/count_buckets/run.sh /tmp/counters.json`. Use `python bench/count_buckets/summarize.py /tmp/counters.json` to summarize recorded foreground durations, writer timings and WAL. The harness always builds the pinned wheel. Its temporary database clone names are checked before installing fixture SQL. The benchmark branch is the only location of the SQL and WSGI adapter.
