# Opening a full alert from a sender receipt

A duplicate can update an alert's `lastReceiveId` while its primary `id` stays the same. The full detail route accepts a primary ID or a prefix of the current receipt ID. Once the next duplicate commits, the previous receipt may return 404. The alert's primary ID is the durable link to keep in a ticket.

With 100,015 synthetic alerts on PostgreSQL 16.16, the median authenticated full response for a recent receipt fell from 70.9 to 3.6 ms with the optional sparse lookup. The same lookup took 3.7 ms instead of 2.1 ms at 115 alerts. On PostgreSQL 18.7 with 95,060 changed receipts out of 100,015 alerts, enabling the final version reduced the median from 92.1 to 5.25 ms. The sparse indexes then occupied 5.39 MiB, and a matched 1,204-row batch generated 20.66 MB of WAL versus 16.14 MB without them. Full canonical primary-ID hits already used four buffers and took about 1.8 ms in the PostgreSQL 16 trial. Enable the experiment only if your desk often follows receipt links at a size where they are slow.

## Trial on a database copy

1. Record a baseline for a canonical parent, a duplicate's latest receipt, a stale link, a short site-defined identifier, a known ambiguous alias and a foreign customer's receipt. Exercise your ordinary authentication and serialization. Save HTTP status, the complete response body for unique hits and the SQL buffer count for each case.
2. Check the target database and schema. The optimized lookup requires an ordinary PostgreSQL table with a single immediate primary key on `id`, ordinary `text` ID and receipt columns, bytewise C/POSIX folding, and no descendant tables or row-security policy. The application resolves standard built-in database functions first. Columns using the database default in C.UTF-8, en_US or an ICU database use the original lookup. UTF-8 encoding itself is fine when the column collation is C/POSIX.
3. Have the DBA inspect both existing index names on the **correct alerts schema**. Install the two indexes from the SQL file on the write primary, one statement at a time, outside a transaction. If an index exists, compare its definition and validity first. An interrupted concurrent build can leave an invalid index; resolve that specific object with the DBA before retrying. A conflicting object is preserved. The application performs no migration. [Index definitions](../sql/receipt-detail-indexes.sql)
4. Set `FASTPATH_RECEIPT_ID_DETAIL = True` in the trial application's configuration and reload the trial workers. Repeat the reads and an ordinary duplicate sender workload. Check response equality, stale link and tenant-denial 404s, WAL generated per accepted receipt and replica lag. Keep the setting false if maintenance or ambiguous-link cost outweighs the read benefit.
5. Revert to `FASTPATH_RECEIPT_ID_DETAIL = False` and reload workers to return to the original loader. The indexes continue to incur write cost until the DBA elects to drop the two verified objects. Physical streaming replicas receive normal index WAL; check replay and resource headroom across sites before rollout.

To inspect the optional indexes with the same schema search path as the service:

```sql
SELECT i.indexrelid::regclass AS index_name, i.indisvalid, i.indisready,
       i.indislive, pg_get_indexdef(i.indexrelid) AS definition,
       pg_size_pretty(pg_relation_size(i.indexrelid)) AS size
FROM pg_catalog.pg_index i
JOIN pg_catalog.pg_class x ON x.oid = i.indexrelid
WHERE i.indrelid = 'alerts'::regclass
  AND x.relname IN ('fastpath_detail_unusual_id', 'fastpath_detail_changed_receipt');
```

At lookup time, the service verifies the method, predicate, key expression, collation, operator class and readiness of both indexes on the selected table in the same SQL statement. If an index is missing or differs, the existing regex lookup supplies the response. Keep the feature disabled on a permanently ineligible deployment to avoid the extra check.

On a disposable copy, estimate the fraction of rows eligible for the changed-receipt index. A NULL latest receipt also meets its partial predicate and cannot match a pasted UUID.

```sql
SELECT count(*) AS alerts,
       count(*) FILTER (WHERE last_receive_id COLLATE "C" IS DISTINCT FROM id COLLATE "C") AS indexed_receipts
FROM alerts;
```

## Which requests benefit

Only the standard full `GET /alert/<identifier>` with a 36-character hexadecimal UUID shape can use the sparse path. The initial canonical primary-key check and its precedence stay in place. The fallback tests the signed-in customer's visible rows in every lookup arm, includes uppercase or extended stored IDs and deduplicates parents matched by multiple arms. A unique match returns the ordinary alert record to the existing serializer. Two distinct visible candidates invoke the original unordered lookup, so the installation retains its existing ambiguous-match behavior. The feature keeps ordinary semantics for short prefixes, custom regexes, other methods, specialized views and site-overridden backends or lookup methods.

Upstream-only installations can evaluate two trigram GIN indexes with their existing application. These also helped short prefixes and ambiguous links on the tested workload, at greater storage, WAL and deferred GIN cleanup cost. Measure the complete sender and replica workload before choosing. [Measured options and reproducible benchmark](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md)
