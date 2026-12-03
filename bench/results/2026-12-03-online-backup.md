# Online physical backup and recovery to an acknowledged Fastpath write

PostgreSQL 18.7 verified and restored all four physical backups to the exact requested receipt cutoff. The two active backup phases and their no-backup controls completed **6,400 of 6,400 offered HTTP requests**, including 3,840 sender duplicates. During the actual backup intervals the largest difference in pooled p99 was +0.33 ms on the generic receiver. Each 176.6 MB backup took about 14.07 seconds on this runner. This fixture's backup checkpoint wrote only two or three dirty buffers. A [separate controlled run starting at 10,733 dirty buffers](2026-12-03-dirty-backup.md) measured substantially larger delays and missed offers under both fast and spread checkpoint modes. [Six-phase hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47052386282)

## During backup

The two active backups ran from 5.000 to 19.077 and 5.000 to 19.063 seconds in their respective phases. Each row compares complete, authenticated calls starting within those matched intervals. Counts can differ by one if a dispatch started just across a boundary. All four active phases had zero errors and zero missed slots.

| Endpoint | Control / backup calls | Median ms, control → backup | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Administrator history | 224 / 225 | 23.75 → 24.12 | 40.76 → 41.28 | 42.57 → 42.67 |
| Acme history | 225 / 226 | 24.98 → 24.95 | 42.50 → 42.02 | 43.93 → 44.03 |
| Zabbix duplicates | 338 / 338 | 6.43 → 6.58 | 7.92 → 8.49 | 25.12 → 25.14 |
| Generic duplicates | 338 / 338 | 6.42 → 6.52 | 8.01 → 8.46 | 24.75 → 25.08 |

The receiver p95s increased by 0.45–0.57 ms in the backup window. The two paired repeats on one host provide limited precision for smaller tail changes. Over all 40 seconds, administrator p99 was 42.57 → 42.64 ms and Acme p99 44.19 → 43.76 ms.

## Transfer, checkpoints and recovery

| Phase (two repeats) | Base-copy duration | Requested / timed checkpoints per phase | Buffers written | WAL-record bytes observed | LSN distance in bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mixed, no backup | — | 0 / 0 | 0 | 631,860–634,006 | 677,680 |
| Mixed, live backup | 14.062–14.077 s | 1 / 0 | 3 | 649,739–650,699 | 19,623,336–19,624,392 |
| Quiet, live backup | 14.067–14.070 s | 1 / 0 | 2 | 7,343–7,344 | 19,271,536–19,271,584 |

The backup requested one fast checkpoint, with 1 ms each of measured write time and sync time. The live-workload WAL counter increased by roughly 16–19 kB compared with its same-cycle control. The LSN distance includes WAL segment switches and padding. It should not be used to estimate the number of bytes occupied by inserted WAL records. The two measures have distinct operational uses, especially for a low-write installation archiving whole segments.

Each SHA-256 manifest covered 1,326 files totaling 176,581,384 bytes. After the additional primary writes, `pg_verifybackup` completed in 126.0–127.5 ms. Copying the already-local verified base, replaying the archive, promoting onto a new timeline and checking the selected database rows took 313.8–316.9 ms. Authenticated HTTP readback followed that interval. Retrieving an off-host backup, network transfer, production failover and service restoration add time in a real recovery exercise.

## What the comparison measured

One standard GitHub-hosted Ubuntu runner used the installed Fastpath wheel at `a6de776d6173f978aba4dbc19b61c40fce87549d` and PostgreSQL 18.7. Each phase created a fresh local PostgreSQL cluster, enabled continuous WAL archiving, seeded 100,000 mixed-tenant alerts plus two 100-entry receiver parents and installed the indexed-history migration. One Gunicorn worker had four HTTP threads and a four-connection native pool. The oldest sender histories sat outside the desk page, so each complete 1,000-event response had a fixed, independently checked digest. [Application source](https://github.com/steliosx/alerta-fastpath/tree/a6de776d6173f978aba4dbc19b61c40fce87549d)

The three 40-second phases were mixed traffic alone, mixed traffic with a real online backup, and a quiet server taking the same backup. A second set reversed phase order. Active phases offered each of two desks eight requests/s and each of the generic and Zabbix receivers twelve duplicate events/s, with one outstanding request per lane and no catch-up queue. All arms warmed the same authenticated paths, took the same setup checkpoint and used the same WAL archive configuration. The quiet arms left the application available and sent no timed requests. For the two backup arms, the driver started `pg_basebackup` at second five with `--checkpoint=fast --wal-method=stream --manifest-checksums=SHA256 --max-rate=12288`. PostgreSQL caps the base data transfer at 12 MiB/s; it streams required WAL separately. The primary, archive and restored instance used private paths on the same host.

For comparisons during backup, the report selects requests by start time. For each control it uses the actual start and end of that cycle's mixed backup. The raw result also retains every scheduled slot, start and completed HTTP wire time, all missing offers, per-phase totals, and checkpoint/WAL counters. Observed p99 uses nearest rank and describes these finite repeat samples.

## How receipt-scoped recovery was checked

After a completed backup, the primary accepted a protected Acme ACK and one more duplicate for each East receiver. The driver read the exact parent ID, duplicate count, most recent receipt UUID and unchanged 100-entry history digest for both receivers. It recorded the ACK receipt count, history length and matching ACK event before issuing a **named PostgreSQL restore point**. The primary then acknowledged a different Acme alert and accepted another, distinct receipt on each sender. Both writes were confirmed on the source. In every case the restore target followed the end LSN in the base-backup manifest, so reaching it required WAL beyond the base itself.

The version-matched `pg_verifybackup` checked the original backup manifest, file checksums and required base WAL. The driver copied that verified backup to a separate private data directory and socket, restored archived WAL and promoted only after PostgreSQL reported stopping at the named point. It compared recovered database rows to both the included and excluded source states. Scoped HTTP reads verified the Acme desk alerts, each East receiver's exact last receipt and count, and denial of an Acme read of East data. Replaying the original retained ACK after restore returned success with the same single receipt and unchanged target history. Manifest hashes, target LSNs, synthetic parent/receipt IDs, source and child timelines and independently read states are in the raw evidence. [PostgreSQL backup verification](https://www.postgresql.org/docs/18/app-pgverifybackup.html) · [Point-in-time recovery](https://www.postgresql.org/docs/18/continuous-archiving.html)

## Reproduce

Use the [exact isolated benchmark workflow and fixture](https://github.com/steliosx/alerta-fastpath/tree/df21b0ef2a2f8aa7e797c8be239ee3c31b628fdf) on disposable Linux. It expects PostgreSQL 18.7 tools in `/usr/lib/postgresql/18/bin`, Python 3.12, the repository's locked dependencies and the pinned Fastpath commit. Run `python bench/online_backup_restore.py --disposable-local` for the comparison, or append `--smoke` for one live backup and restore. From this evidence checkout, `python bench/summarize_online_backup.py bench/results/2026-12-03-online-backup.json.gz` checks the raw record and regenerates matched timing and checkpoint summaries. [Full measurements](2026-12-03-online-backup.json.gz) · [Initial restore smoke](https://github.com/steliosx/alerta-fastpath/actions/runs/47052013686) · [Raw smoke](2026-12-03-backup-smoke.json.gz)
