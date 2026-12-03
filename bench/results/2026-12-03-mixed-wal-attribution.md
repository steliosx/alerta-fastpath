# Why broad history reads changed WAL during duplicate ingestion

The original mixed test observed roughly 8 KB of physical PostgreSQL write-ahead log (WAL) per successful receiver POST during flat history reads, and roughly 0.5 KB with indexed history reads. A controlled follow-up traced the difference to **updates of the two hot sender rows in the alerts heap**. Broad scans themselves produced little statement WAL. The number of accepted senders, authenticated desks, optional indexes, and freezing and warming the fixture each had an independent control. [Original mixed test](2026-12-03-mixed-history-senders.md) · [PostgreSQL 18.7 attribution run](https://github.com/steliosx/alerta-fastpath/actions/runs/47043742095)

## Fixed traffic exposes the difference

Each row below covers two balanced phases on 100,000 background alerts. The two receivers offered and received exactly 400 HTTP duplicates total in about eight seconds. Two authenticated desks completed 16 reads, each returning its expected 1,000 entries. The writer rate was 25 offers per second **per receiver**. Maximum client delay from scheduled sender offer to request start was 10.27, 11.01 and 0.51 ms respectively. Sender receipt acceptance and persisted history checks passed in all three configurations.

| Post-checkpoint fixture | Flat, original schema | Flat, two indexes | Indexed, same two indexes |
|---|---:|---:|---:|
| Measured seconds | 8.012 | 8.010 | 8.001 |
| Total physical WAL bytes | 3,188,456 | 3,337,040 | 206,888 |
| WAL bytes per successful POST | 7,971 | 8,343 | 517 |
| WAL bytes attributed to UPDATE alerts | 3,040,022 | 3,178,495 | 95,671 |
| Full-page image bytes targeting alerts | 2,863,216 | 2,808,832 | 0 |
| Alerts heap-only tuple update (HOT) block references | 36 | 38 | 400 |

PostgreSQL's physical records contain ordinary heap `UPDATE`, associated B-tree writes, and full-page images on the flat-read arms. With indexed reads, all 400 sender updates used the heap-only path. A HOT update can keep the successor on the same heap page and avoid extra index entries. Each ordinary update can reference several blocks. The archived raw block-reference counts therefore should not be interpreted as transaction counts.

- **Sender-only control.** All three configurations accepted 1,689 duplicates within about eight seconds. All 1,689 updates of the alerts heap used HOT in each configuration. The normalized `UPDATE alerts` statement produced 403,294, 403,370 and 403,445 WAL bytes respectively. The whole cluster in the third configuration also emitted unrelated database page images, which is why whole-cluster LSN deltas should be checked against statement and relation counters.
- **Desk-only control.** The 16 authenticated reads generated about 3.5 KB of normalized key-usage and timer writes in every configuration. No alerts-heap full-page images appeared. One arm included unrelated database work.
- **Unpaced mixed control.** On the original fixture the two closed-loop senders generated 8,252, 8,615 and 500 physical WAL bytes per accepted receipt. Within the same two-index schema, the flat-read arm had 57 alerts HOT block references for 1,034 accepted receipts. Indexed reads had 1,606 for 1,606. All saturated desk reads overlapped an in-flight request from each receiver.
- **Frozen and warmed control.** The same fixed offers with `VACUUM (FREEZE, ANALYZE)` and a full history-array read beforehand generated 7,977, 8,457 and 558 WAL bytes per receipt. This preparation preserved the difference. The fixture used checksums, full-page writes and synchronous commits, disabled WAL compression, and began after a checkpoint. Compression, table fill, checkpoint interval, background maintenance, number of independently modified parents and usable page space can materially change the number of bytes on a real installation.

The SQL results support a specific explanation: longer-running desk statements can leave older tuple versions visible while the senders keep updating the same two parents. Limited reusable space on the current page can force a successor onto another page. The measured physical differences are direct observations. A follow-up independently held or released a read-only snapshot at 40, 200 and 800 ms, and compared measured heap-page headroom. [Snapshot counterfactual and results](2026-12-03-held-snapshot-causality.md)

## Reproduction and scope

The 48 large phases cover flat/no-index, flat/with-index and indexed reads across two fixture preparations and four traffic profiles, once forward and once reversed on fresh physical clones. One exact wheel at `b8bd741adaecc9a5a2874ee0d7c83933a8f73173` served all arms. The run validated 19,888 duplicate receipts and 288 authenticated desk reads. `pg_stat_statements` recorded normalized statement counters. `pg_walinspect` identified physical record type, relation and full-page bytes between the captured insert LSNs. A flush marker followed the end fence. The raw evidence contains the aggregate counters and timings. Diagnostic extensions were confined to the one disposable hosted cluster. [Benchmark source](https://github.com/steliosx/alerta-fastpath/blob/b10c753/bench/mixed_history_wal.py) · [1k smoke](2026-12-03-mixed-wal-1000.json.gz) · [100k raw evidence](2026-12-03-mixed-wal-100000.json.gz) · [Calculated per-cell totals](2026-12-03-mixed-wal-summary.json)

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
python bench/mixed_history_wal.py --disposable-local --product b8bd741adaecc9a5a2874ee0d7c83933a8f73173 --rows 100000 > mixed-wal.json
python bench/summarize_history_wal.py mixed-wal.json
```

Two preparatory 1k attempts stopped before the full matrix. One requested columns from the wrong WAL inspection function. The other required continuous request overlap in a deliberately paced traffic cell. The passing fixture counts actual overlap for paced offers and requires continuous overlap for saturated traffic.
