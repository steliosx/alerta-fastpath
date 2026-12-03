# Physical backups with dirty alert pages

A spread checkpoint finished its online backup in **50.69–52.59 seconds**, about twice as long as fast (24.51–29.52 seconds), and served **224 more of the same 6,000 HTTP offers**. Both backup modes completed fewer requests than the no-backup control. All four freshly restored databases reproduced the exact acknowledged-write cutoff. These results come from a capped single host where backups and application traffic shared disk bandwidth. [Six-phase hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47055939469)

### Completion versus backup duration

| Management operation | Completed / 6,000 offers | Missed offers | HTTP errors | Dirty pages written by checkpoint in each repeat | Checkpoint write / sync time | Entire backup command |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| No backup | 5,471 | 529 | 0 | 0 | 0 | — |
| Fast checkpoint | 4,702 | 1,298 | 0 | 10,733 | 1.75–1.80 s / 0.99–3.49 s | 24.51–29.52 s |
| Spread checkpoint | 4,926 | 1,074 | 0 | 10,733 | 29.12–29.52 s / 0.001 s | 50.69–52.59 s |

Every phase started the management operation with exactly **10,733 dirty database buffers** (83.85 MiB at 8 KiB each), including 7,030 buffers for the alerts heap. Each online backup requested one checkpoint, and no automatic timed checkpoint ran in any arm. The control also missed offers, so assigning all 1,298 fast or 1,074 spread misses to backup would overstate the effect. Within the actual fast-backup intervals, fast served 1,052 of 2,161 scheduled offers versus 1,727 on the matched control. In the longer spread intervals, spread served 3,110 of 4,132 offers versus 3,604 on its matched control.

### Operator and sender latency during the backup

The table compares completed calls that started anywhere in the backup command, including checkpoint, file copy and final synchronization. The same-cycle control uses exactly the same time boundaries. These are nearest-rank quantiles pooled over two reversed-order repeats on one runner. Seconds-long waits occurred in both controls as well as under backup. Completion and latency should be read together because a blocked lane drops further scheduled slots.

| Mode | Endpoint | Completed calls, control / backup | p95 ms, control → backup | p99 ms, control → backup |
| --- | --- | ---: | ---: | ---: |
| Fast | Admin history | 344 / 213 | 41.9 → 561.4 | 1,921 → 3,778 |
| Fast | Acme history | 346 / 212 | 43.9 → 560.5 | 1,985 → 5,120 |
| Fast | Generic duplicates | 518 / 313 | 19.1 → 148.8 | 397 → 2,693 |
| Fast | Zabbix duplicates | 519 / 314 | 19.5 → 146.4 | 409 → 2,728 |
| Spread | Admin history | 718 / 621 | 41.1 → 42.7 | 436 → 1,009 |
| Spread | Acme history | 722 / 626 | 43.3 → 44.1 | 385 → 1,483 |
| Spread | Generic duplicates | 1,081 / 930 | 8.8 → 23.1 | 27 → 756 |
| Spread | Zabbix duplicates | 1,083 / 933 | 10.1 → 22.6 | 29 → 824 |

The two backup modes had different elapsed windows, which is why their control samples differ. Across the *whole* common 75 seconds, admin p99 was 48 ms for control, 829 ms for fast and 899 ms for spread. Acme p99 was 46, 1,018 and 901 ms respectively. Spread preserved typical desk response times during its longer operation and reduced total dropped offers versus fast in both repeats. Neither mode protected the far tail at this shared resource budget. This experiment measures the entire backup operation; it cannot apportion every stall between checkpoint writes, WAL archiving, base file copying, final synchronization and other consumers of the same device.

Four manifests each covered 1,326 files totaling 187,583,242 bytes. Manifest and base-WAL verification took 133–135 ms; copying the already-local base and recovering database state took 8.49–9.19 seconds. Over each 75-second window observed WAL-record bytes were 1.77–1.78 MB for control, 1.60–1.61 MB for fast and 1.64–1.65 MB for spread. Lower completed write counts contribute to those differences. Corresponding LSN distances were approximately 1.86 MB, 21.39–21.43 MB and 20.69–21.03 MB; base backup WAL segment switches include padding. The unrounded per-phase data and pre-launch counter snapshots are available in the [full measurement](2026-12-03-dirty-backup.json.gz).

## Working set and resource limits

Each phase started with a fresh PostgreSQL 18.7 primary and the installed Fastpath wheel at `a6de776d6173f978aba4dbc19b61c40fce87549d`. The database held 100,000 synthetic mixed-tenant alerts and two additional East receiver parents with 100 history entries each. Before every phase the driver took a setup checkpoint, then updated the duplicate counter on the same deterministic set of 8,000 alerts. The workload left the four scheduled HTTP streams and their reads of immutable history intact. The driver read the dirty-buffer count immediately after the update and again at the management operation, checked that the prior checkpoint LSN had stayed fixed and rejected an imbalance greater than 4% in either database or alert-heap buffers at that point. Counts for the heap include buffers of its relation forks.

All six phases used 256 MiB of shared buffers, a 2 GiB `max_wal_size`, a 150-second `checkpoint_timeout` and a `checkpoint_completion_target` of 0.20. Those last two settings give a spread checkpoint a roughly 30-second pacing target for this bounded comparison. Longer targets can keep a backup waiting much longer. A background sampler read `pg_buffercache`, `pg_stat_checkpointer` and `pg_stat_progress_basebackup` every two seconds in all three arms. Each phase included WAL archiving on the same volume. Background autovacuum on the benchmark alert table and its TOAST table was disabled in every arm.

The PostgreSQL processes, Gunicorn, load clients, archiver, backup and recovery tools shared one kernel cgroup on a standard GitHub-hosted Ubuntu runner. It had a CPU quota of two cores and a single backing-device budget of 64,000,000 bytes/s read and 32,000,000 bytes/s write. A 128 MiB direct read measured 61.82 MiB/s and a 128 MiB direct write measured 31.79 MiB/s on that device in the same cgroup before the experiment. Kernel/device caching and unrelated host activity still affect elapsed time. The disk remained local to the runner.

## HTTP demand and physical recovery

Each 75-second phase offered eight authenticated 1,000-entry history reads/s per desk (administrator and Acme) and twelve individual authenticated duplicate events/s per receiver (generic and Zabbix). Each stream allows one in-flight request; expiration of a scheduled offer is recorded as a miss. A rate cap or insufficient client/application capacity can therefore reduce completions without producing HTTP errors. The runner validated the entire expected response digest for both history views, unique receipt IDs across both senders, durable duplicate counts and unchanged 100-entry histories. Dispatch scheduling and body verification used the same CPU quota as the server.

The first cycle ran control, fast, spread. The second ran spread, fast, control. At five seconds the backup arms invoked `pg_basebackup` with their respective checkpoint mode, streaming WAL, SHA-256 manifest checksums and a 12 MiB/s base-data cap. The no-backup arm measured the same state at five seconds. For each timed comparison, the exact interval from the start to the end of the matching backup selects completed calls by start time, including in the same-cycle control. Comparisons of full-window delivery retain every offered slot.

Every physical backup was tested separately with `pg_verifybackup`, followed by recovery of a second data directory from the base and additional archived WAL to a named post-backup restore point. Before that point the primary had acknowledged one Acme alert and appended a distinct receipt to each East sender; it subsequently acknowledged a different alert and accepted two new sender receipts. The restored database had to match the earlier state exactly, including the sender histories and ACK event/receipt, deny an Acme attempt to read East data, and replay the retained ACK without a second write. Source and restored instances had distinct timelines. The measured recovery interval begins with copying the verified, already-local base and ends with database-state verification; HTTP readback follows. [Recovery procedure and first comparison](2026-12-03-online-backup.md)

## Reproduce

Run the [immutable manual hosted workflow and fixture](https://github.com/steliosx/alerta-fastpath/tree/d069775e6e058a93a85d514dc48c300ecaa1793c) on a disposable worker with the pinned application commit reachable in Git. The workflow installs the locked Python dependencies and PostgreSQL 18.7, resolves the backing block device and verifies the actual kernel limits before starting PostgreSQL. Use workflow input `smoke=true` for one spread backup and recovery or `smoke=false` for the counterbalanced comparison. The finite verifier in this evidence checkout accepts the compressed measurement directly with `python bench/summarize_dirty_backup.py bench/results/2026-12-03-dirty-backup.json.gz`. [Hosted comparison](https://github.com/steliosx/alerta-fastpath/actions/runs/47055939469) · [Raw comparison](2026-12-03-dirty-backup.json.gz) · [Independent smoke](https://github.com/steliosx/alerta-fastpath/actions/runs/47055393860)
