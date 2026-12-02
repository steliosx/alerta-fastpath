# Desk latency during PostgreSQL maintenance

This observer measures two desk SQL clients on a disposable primary while a standby replays its WAL. One quarter of operations update a known open alert and commit. The others read and verify the latest 15 open alerts through a tenant-scoped index. The synthetic table models the columns and indexes needed for this workload. Alerta's HTTP housekeeping, plugin hooks, audit, failover and WAN paths need separate tests.

Each phase reseeds 4,096 alerts in each of two tenants, updates all rows twice to create churn, analyzes the table and waits for replica replay. Automatic vacuum is disabled only on the disposable fixture. The foreground workload begins as the maintenance operation starts and continues for at least 64 operations per client. The probe reports p95 separately for operations overlapping maintenance and for all operations. A physical streaming backup includes its own fast checkpoint. The runner verifies its manifest and WAL with `pg_verifybackup` after measuring foreground overlap.

For the cleanup trial, only east's 1,024 old closed/expired alerts qualify. The runner checks the full set of surviving east IDs, west's 4,096 retained alerts, and every committed desk write. It checks both sites' totals after replay. Lease-like skipping is limited to this prototype's `SKIP LOCKED` SQL; an empty batch can mean rows are locked in a real system. A production job needs a later pass for skipped rows.

The WAL gap is a sample of the primary flush position minus the standby's replay position, read in that order. It can miss short peaks. A successful final catch-up verifies state at the end of the workload. It cannot establish the maximum recovery-point loss of a remote site. Dead tuple counts are PostgreSQL statistics estimates; indexes and reusable table pages can keep disk space after ordinary vacuum.

## Reproduce

Use a non-root account with PostgreSQL server binaries, `pg_basebackup`, `pg_verifybackup`, `pg_waldump` and the project's Python environment. Both clusters use private Unix sockets. Set `FASTPATH_PG_TMPDIR` to a short, disk-backed directory and use `FASTPATH_PG_BINDIR` or `FASTPATH_PG_SHAREDIR` if required by the local installation.

```sh
python -m bench.desk_maintenance_probe --output maintenance-forward.json
python -m bench.desk_maintenance_probe --reverse --output maintenance-reverse.json
```

Vary `--rows`, `--clients` and `--min-requests` on the intended machine. Keep the CPU cap, storage, dataset and foreground mix consistent for a comparison.

## Laptop observations

PostgreSQL 18.6 ran in a shared 70%-of-one-CPU, 600 MiB process group. Forward and reverse runs used fresh clusters and opposite phase orders. Latency and gap values below refer to the overlap interval.

| Operation | Wall seconds, forward / reverse | Overlapping operations, forward / reverse | Desk p95 ms, forward / reverse | Largest sampled replay gap, bytes, forward / reverse |
| --- | ---: | ---: | ---: | ---: |
| No maintenance, 150 ms control | 0.15 / 0.15 | 38 / 33 | 33.76 / 40.98 | 776 / 1,344 |
| Housekeeping, 32-row commits | 1.09 / 1.06 | 254 / 250 | 35.39 / 36.01 | 4,544 / 4,184 |
| Housekeeping, 256-row commits | 0.15 / 0.11 | 33 / 33 | 38.38 / 32.24 | 30,728 / 30,944 |
| Housekeeping, 1,024-row commit | 0.03 / 0.05 | 10 / 9 | 36.08 / 51.21 | 1,248 / 872 |
| VACUUM (ANALYZE) | 0.05 / 0.08 | 11 / 19 | 37.92 / 39.69 | 224,920 / 158,984 |
| CHECKPOINT | 1.48 / 0.41 | 302 / 103 | 41.94 / 35.47 | 15,912 / 15,936 |
| Verified physical backup | 21.38 / 16.05 | 4,570 / 3,502 | 38.93 / 38.33 | 520,384 / 520,680 |

At 256 rows per transaction, cleanup used four commits to remove all 1,024 eligible records. The 32-row arm took roughly a second in each order. The single-commit arm caught only 9–10 overlapping operations, leaving its tail latency and peak replay gap poorly sampled. Manual vacuum reduced estimated dead tuples from 16,384 to 2 and 4 while desk writers continued.

The compressed two-update churn fixture and local asynchronous sockets do not represent an eight-hour production shift. Record actual WAL rate, replica delay, backup size, long-running transactions and disk throughput before selecting a maintenance window. [Forward run](../bench/results/2026-12-02-desk-maintenance-laptop.json) · [Reverse run](../bench/results/2026-12-02-desk-maintenance-reverse-laptop.json)

## Fillfactor and autovacuum under compressed churn

`python -m bench.desk_maintenance_probe --storage --output storage.json` creates four new 4,096-row tables. It crosses heap fillfactor 100/75 with per-table vacuum threshold and scale factor 50/0.20 or 10/0.02. Each table receives the same twelve commits updating successive 5% stripes. None changes an indexed column. The isolated server checks autovacuum work every second. Twelve seconds of pacing leaves time for actual vacuum workers to run. This is a compressed churn experiment, not an eight-hour soak.

| Fillfactor | Threshold / scale | HOT updates out of 2,459 | Autovacuums | Final estimated dead tuples | Heap bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 50 / 0.20 | 2,151 | 1 | 104 | 909,312 |
| 100 | 10 / 0.02 | 2,050 | 12 | 0 | 909,312 |
| 75 | 50 / 0.20 | 2,459 | 1 | 215 | 1,122,304 |
| 75 | 10 / 0.02 | 2,459 | 12 | 0 | 1,122,304 |

Fillfactor 75 traded 23% more heap space for avoiding index maintenance on every measured update. More frequent vacuum cleared estimated dead tuples in this run, with twelve vacuum passes. On a real deployment, repeat with actual changes to indexed status, timestamp and search columns, realistic long transactions, the normal launcher interval and full shift-length traffic before setting table policy. [Compressed storage trial](../bench/results/2026-12-02-desk-storage-laptop.json)
