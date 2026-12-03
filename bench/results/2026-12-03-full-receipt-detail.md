# Opening a full alert by its latest receipt or a stale link

A sender's first alert ID and its most recent receipt ID can differ after a duplicate. An operator pasting either into `GET /alert/<identifier>` expects the same full record, including history and customer-scoped detail. A previous receipt can become stale as soon as the next duplicate commits.

On a 100,015-alert database, unmodified Alerta 9.1.0 reduced the median time to open a current receipt from **75.0 to 8.4 ms** with two PostgreSQL trigram indexes. That option also helped short legacy links. An experimental Fastpath lookup for full UUID-shaped links took **3.6 ms**, compared with **70.9 ms** for its ordinary lookup with the same sparse indexes present. The sparse indexes occupied **64 KiB** while 0.51% of alerts held a different receipt. Both index designs increased write traffic. A site that mostly opens canonical Fastpath primary IDs already gets an indexed lookup, about 1.8 ms here. [PostgreSQL 16 run](https://github.com/steliosx/alerta-fastpath/actions/runs/47084443160)

## What reached the desk

These are warm, full HTTP response times in milliseconds on PostgreSQL 16.16. Each cell is the median of ten samples across two fresh database copies. Five timed requests followed one warm request on each visit, and the second visit reversed the application and case orders. All columns below use the same 100,015 alerts with 512 differing latest receipts. The Fastpath control is the integrated application at `144e0ea`. The opt-in and opt-out columns use the **same** candidate wheel and two sparse indexes.

| Full detail request | Alerta 9.1.0 | Alerta + GIN | Fastpath control | Control + GIN | Sparse off | Sparse on |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hot canonical parent | 75.28 | 8.15 | 1.83 | 1.91 | 1.98 | 1.83 |
| Exact latest receipt | 75.00 | 8.38 | 70.17 | 2.83 | 70.93 | 3.62 |
| Missing or stale full ID | 74.74 | 7.46 | 69.44 | 2.50 | 71.69 | 3.39 |
| Uppercase receipt in the request | 75.00 | 8.30 | 69.81 | 2.69 | 70.31 | 3.53 |
| UUID continued by a site suffix in storage | 75.73 | 8.39 | 69.88 | 2.68 | 69.65 | 3.62 |
| Tenant-visible receipt shadowed by another tenant's primary ID | 75.62 | 7.90 | 69.84 | 2.47 | 70.18 | 3.81 |
| Foreign customer's receipt, HTTP 404 | 74.68 | 7.44 | 70.41 | 2.42 | 70.64 | 3.43 |
| Short site-defined prefix | 67.44 | 7.53 | 60.92 | 2.03 | 63.48 | 66.02 |
| Same visible receipt on two different alerts | 76.10 | 8.08 | 70.02 | 2.42 | 71.41 | 78.84 |

The exact Fastpath receipt lookup used 9,094 shared buffer hits plus reads per request with the stock schema, 102 with GIN, and 49 with the sparse opt-in, including its initial primary-key check. A hit can refer to a page already in memory. The query for an ambiguous receipt intentionally invokes the existing unordered regex lookup after finding a second distinct visible parent. This costs an extra statement and can be slower. The fixture verified the same winner with the sparse feature off and on for each matched layout and visit. PostgreSQL can choose a different legal winner when the physical layout or plan changes.

With 19,821 changed receipts (19.82%), the same-index exact Fastpath lookup fell from 70.59 to 3.41 ms, using 50 buffers. At 115 alerts the candidate instead rose from 2.14 to 3.73 ms. At 1,015 it rose from 2.56 to 3.61 ms, and at 10,015 it fell from 7.82 to 3.50 ms. These are manual deployment crossover observations with this schema and CPU. The application flag remains an explicit operator choice. [Small fixtures and fallback controls](2026-12-03-receipt-detail-small.json.gz)

## Write cost and index space

The PostgreSQL 16 values below use the unmodified integrated Fastpath writer, on fresh copies of the fixture with each index layout. Each database clone received four live synthetic generic alert streams, 16 confirmed duplicates per stream. A separate update then replaced the same 1,204 latest IDs, verified by a digest of the updated primary keys. It started after a checkpoint. The benchmark emptied GIN pending lists before each measured segment and recorded explicit post-segment cleanup separately. Values below are medians of the two clone visits. MB is decimal.

| Changed receipts | Layout | Extra index space | HOT updates / 1,204 | Foreground update WAL | Additional forced GIN cleanup WAL |
| --- | --- | ---: | ---: | ---: | ---: |
| 0.51% | Stock | 0 | 127 | 16.14 MB | — |
| 0.51% | Two sparse B-trees | 64 KiB | 0 | 16.85 MB | — |
| 0.51% | Two GIN trigrams | 25.63 MiB | 0 | 18.43 MB | 24.10 MB |
| 19.82% | Stock | 0 | 129 | 15.57 MB | — |
| 19.82% | Two sparse B-trees | 1.16 MiB | 0 | 17.29 MB | — |
| 19.82% | Two GIN trigrams | 25.67 MiB | 0 | 17.86 MB | 24.71 MB |

Across the 64 live duplicates on the mostly unchanged population, the stock, sparse and GIN layouts recorded about 40, 114 and 167 kB foreground WAL respectively. Forced cleanup after the GIN sender block added 6.62 MB. With 19.82% changed receipts the corresponding amounts were 56, 481 and 169 kB, plus 6.78 MB GIN cleanup. The Fastpath clones accepted roughly 380–396 duplicates/s across this brief four-stream phase. This phase verifies actual receipt updates and exposes index write amplification. Measure longer sustained rates, checkpoints, normal autovacuum and replica replay in your own topology before accepting that cost. WAL insert-LSN differences include full-page images and other cluster activity; forcing pending-list cleanup changes its timing and batching. The runs used one database host.

## PostgreSQL 18 and a mature receipt population

A second four-core hosted runner exercised PostgreSQL 18.7 and the final application implementation at `419d1e6`. It also used a database where **95,060 of 100,015 alerts** had a different latest receipt. Compare each row within this run; absolute times differed across runners.

| Latest receipt on PostgreSQL 18.7 | 19.82% changed | 95.05% changed |
| --- | ---: | ---: |
| Upstream stock → upstream + trigram GIN | 104.29 → 11.48 ms | 100.64 → 11.84 ms |
| Integrated control → control + trigram GIN | 93.09 → 3.80 ms | 89.59 → 3.92 ms |
| Final sparse candidate off → on, identical indexes | 106.21 → 5.18 ms | 92.10 → 5.25 ms |

The sparse lookup visited 51 buffers for the exact receipt at both densities. At 95.05% the scoped missing/foreign reads took 4.83 ms and a same-tenant ambiguous receipt rose from 91.86 to 104.83 ms. The two sparse indexes occupied 5.39 MiB. The matched 1,204 updates generated 16.14 MB foreground WAL on the stock layout, 20.66 MB on sparse and 18.18 MB on GIN plus 23.64 MB in its forced pending-list cleanup. The 64 confirmed duplicates produced about 56 kB foreground WAL with stock versus 536 kB on sparse. A smaller index can still substantially increase receipt-write WAL on a busy installation. PostgreSQL 18 also showed the small-table trade-off. At 115, 1,015 and 10,015 rows, latest-receipt medians with the feature disabled/enabled were 2.96/5.15, 3.67/5.08 and 10.90/5.02 ms respectively. [PostgreSQL 18 large measurements](2026-12-03-receipt-detail-pg18-100k.json.gz) · [Small measurements](2026-12-03-receipt-detail-pg18-small.json.gz) · [Final two-version workflow](https://github.com/steliosx/alerta-fastpath/actions/runs/47087264254)

The final candidate retained the original scoped lookup for missing indexes, same-named but incorrectly defined indexes, an alternate column collation and a table with row security enabled. A site override of the Python loader returned its expected redacted text using the original query. The row-security fixture verified fallback even for a database owner who bypasses row policies; it did not qualify custom policies. Only standard C/POSIX ID comparison qualified. Both PostgreSQL 16.16 and 18.7 passed the final small admission matrix. [PostgreSQL 16 final fixture](2026-12-03-receipt-detail-pg16-final-small.json.gz) · [PostgreSQL 18 final fixture](2026-12-03-receipt-detail-pg18-small.json.gz)

## Wide records and ambiguous receipts

The 10,015-alert follow-up attached 128 KiB of raw sender data and 100 history entries to a unique receipt and to both possible parents of a second receipt. Each complete HTTP response was about 189 kB as canonical JSON and the fixture compared its entire digest on every request. On PostgreSQL 16.16 the original resolver returned both possible full rows to Python before executing the existing ambiguous lookup, taking 15.00 ms median. The final resolver returned one empty marker and left full-row loading to the existing lookup, taking 12.33 ms. With the feature disabled the ambiguous case took 10.73 ms. The unique wide receipt took 10.45 ms off and 5.81 ms on. Each figure has sixteen timed samples in matched opposite orders. PostgreSQL statement statistics confirmed two probe rows for the previous ambiguous path and one for the final version. PostgreSQL 18.7 repeated the wide ambiguous comparison at 21.68 versus 17.95 ms and measured the unique wide receipt at 15.04 ms off versus 8.09 ms with the final candidate on. [PostgreSQL 16 wide results](2026-12-03-receipt-detail-pg16-final-small.json.gz)

## Options for an upstream-only installation

For upstream sites with custom Python hooks, start with the exact slow URL and its PostgreSQL statement. Look for a case-insensitive `id ~* '^…' OR last_receive_id ~* '^…'` predicate and a large count of visited pages. Two trigram GIN indexes allowed PostgreSQL to combine both lookup arms without an application modification. Try the following on a **disposable copy**, using your installation's alerts schema and the extension's operator-class schema. Inspect existing index definitions first. A DBA must execute each concurrent index build outside a transaction.

```sql
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX CONCURRENTLY lab_detail_id_trgm ON alerts USING gin (id gin_trgm_ops);
CREATE INDEX CONCURRENTLY lab_detail_receipt_trgm ON alerts USING gin (last_receive_id gin_trgm_ops);
ANALYZE alerts;
```

Replay a current duplicate receipt, a stale one, a primary ID, a short custom prefix and a foreign-customer link through the actual authenticated site. Compare response bodies, filters, HTTP latency, buffers, index sizes and WAL/replay lag while senders are active. Short expressions without enough usable trigrams may stay expensive. If your application usually opens its primary ID directly, compare the benefits against the permanent write and replica cost before installing these indexes.

The Fastpath alternative qualifies two sparse B-trees precisely and limits them to the ordinary full GET. It keeps the original loader for short/custom regexes, custom loader overrides and unsupported schemas. It can serve exact latest IDs, unusual stored case, UUID continuations and scoped misses through the sparse indexes. A sender can place a newer receipt between two requests. This preserves the existing latest-receipt contract and never creates a receipt archive. The earlier queue experiment measured a separate endpoint with projected rows; the earlier sparse ACK experiment tested membership for alert actions. [Operator queue evidence](../../docs/operator-queue.md#reproduce-the-index-trial) · [Sparse ACK study](https://github.com/steliosx/alerta-fastpath/blob/4adef82/bench/results/2026-12-03-sparse-id.md)

## Reproduce

The harness installed the public Alerta 9.1.0 wheel (SHA-256 `50e3d49655e14a2361341871901b9a23a8a99658c1c93316a636f8585ab3e2df`) and separate, locally built control/candidate wheels with the same hash-locked Python dependencies. It used one Gunicorn worker with four threads, loopback HTTP, two customer scopes, signed test identities, a warm 32 MiB PostgreSQL buffer pool and a disposable C-locale cluster. The Fastpath arms were configured for four native pool slots. Compare index changes **within one application**. A stock-vs-Fastpath comparison also includes their connection handling and other integrated changes. Synthetic alert contents, local reads and two orderings limit generalization. It measured neither eight-hour tail latency nor live multi-site failover.

The large fixture required authentication for every protected request, returned 401 on anonymous startup checks, preserved eleven unique full-JSON digests per population, verified authorized sets for ambiguous IDs and checked parent precedence and tenant isolation. Five of sixteen cases per layout check a 404 or the set of allowed winners. Each of 24 clones accepted 64 live duplicate receipts, retained four correct parents, exposed the four latest receipts and returned 404 for the preceding four links. All controlled updates affected the same 1,204 rows. The small fixtures checked exact SQL fallback with same-named wrong index definitions and a different column collation. The large fixture also exercised missing indexes and a site loader with deliberate text redaction.

Reproduce the original PostgreSQL 16 qualification on a disposable Linux x86-64 machine with CPython 3.12, PostgreSQL 16 tools including `initdb`, `pg_ctl` and `pg_stat_statements`, plus PgBouncer available on PATH. Use a checkout at exact driver `b42cc6a8b5717c4ca8a4daff11960318a2ff7f83`, which contains both application SHAs. Supply an empty private directory for the virtual environments. The fixture refuses to run without `--disposable-local` and uses a private database socket.

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/16/bin
rig=$(mktemp -d)
bash bench/full_receipt_detail/build.sh "$rig"
"$rig/control/venv/bin/python" -I bench/full_receipt_detail/admission.py --disposable-local --rig "$rig" > small.json
"$rig/control/venv/bin/python" -I bench/full_receipt_detail/run.py --disposable-local --rig "$rig" > full.json
```

For the final PostgreSQL 18 and wide-record comparison, check out the driver at `0d1a1536544aed4e50fc2b19bd6fcfb17f8664b9`, set `FASTPATH_PG_BINDIR` to your PostgreSQL 18 binary directory and pass `--dense` to `run.py`. The same driver also ran its small fixtures on PostgreSQL 16.

The hosted logs contain the same gzip bytes split into base64 chunks after the `FULL_RECEIPT_DETAIL_GZIP` and `FULL_RECEIPT_SMALL_GZIP` markers. Concatenate the chunks for a single job and marker before base64 decoding.

Run `python3 bench/full_receipt_detail/summarize.py bench/results/2026-12-03-receipt-detail-*.json.gz` on this evidence branch to check coverage and to reproduce the aggregated times and buffers. [Large raw data](2026-12-03-receipt-detail-100k.json.gz) · [Small raw data](2026-12-03-receipt-detail-small.json.gz) · [Exact measured Fastpath candidate](https://github.com/steliosx/alerta-fastpath/commit/fc54b8905d09f6e8f14d86b58e9b6c73c2c6b6ff) · [PostgreSQL 16 workflow](https://github.com/steliosx/alerta-fastpath/actions/runs/47084443160)
