# Deploying indexed history

The PostgreSQL history indexes are optional. The worker defaults to flat history. This procedure installs the versioned helper function and two partial B-tree indexes for unfiltered shallow pages on a permanent ordinary `alerts` table with a nondeferred `id` primary key and `HISTORY_LIMIT = 100`. Use the Fastpath checkout matching your application package, its Python environment with psycopg2, and a trusted application schema where only the DBA can create or replace objects.

## Install and verify

1. Keep `FASTPATH_INDEXED_HISTORY = False` in the application configuration. Connect **directly to the writable PostgreSQL primary** using a protected libpq service or local socket. The installer uses autocommit, session state and an advisory lock. Run as the schema owner with catalog access including `pg_control_system()`, permission to create temporary objects, and permission to analyze the table. Budget disk, WAL and standby replay headroom for two concurrent index builds. An active writer or an old snapshot may delay the build. Set connection timeouts appropriate to your maintenance window.
2. In a private directory, run the following with your schema and service. Preserve the manifest only after successful exit. Its trusted primary identity, definitions, timeline and WAL fence are used for subsequent checks.

   ```sh
   umask 077
   PGSERVICE=primary-dba python scripts/indexed-history-migration.py install --schema desk > history-manifest.tmp &&
     mv history-manifest.tmp history-manifest.json
   PGSERVICE=primary-dba python scripts/indexed-history-migration.py verify --schema desk --role primary --manifest history-manifest.json
   ```

   The installer parses the shipped SQL on the connected PostgreSQL version. It compares the existing function to a session-local reference function and compares each index to an equivalent index on an empty temporary copy of the table. It checks the target table, key order and directions, access method, collation, operator classes, predicate, uniqueness and readiness. It creates missing objects in dependency order and runs `ANALYZE`. Repeating a completed install keeps valid objects and produces a fresh fence. A conflicting definition or wrong object kind requires DBA review. The installer never replaces or drops existing objects.

3. Connect directly to **each database member eligible for promotion**, including the other data site. Run the read-only verification once each receiver is streaming. The etcd-only witness has no database to check.

   ```sh
   PGSERVICE=standby-dba python scripts/indexed-history-migration.py verify --schema desk --role standby --manifest history-manifest.json
   ```

   Require a matching physical cluster, database, schema, table, major version, function, valid index definitions and replay LSN at or beyond the manifest fence on its originating timeline. On a disconnected receiver or changed timeline, reunite the members under the actual primary, then issue and verify a fresh manifest. Route verification using each member's direct address. Ensure it does not transparently redirect to the primary. Newly added or rebuilt promotion candidates also need verification.

4. Set `FASTPATH_INDEXED_HISTORY = True` in the Python application config, then roll the workers. Startup checks the database it reached. A running worker caches that decision. Test authenticated all-customer and single-customer recent history through the intended primary route; include a filtered request and a page beyond the indexed range.

## Recover an interrupted build

An interrupted `CREATE INDEX CONCURRENTLY` may leave an invalid index occupying the intended name. The installer reports a matching invalid/unready index separately from a mismatched definition. After restoring a healthy writer and clearing the blocker, rerun the installer. It resumes automatically when a step left no object. An invalid object needs an explicit DBA decision.

Inspect the exact schema, table, index OID, builder activity and definition on that primary. Set the application schema in place of `desk`:

```sql
SELECT c.oid, n.nspname, c.relname, i.indrelid::regclass AS target,
       i.indisvalid, i.indisready, i.indislive, pg_get_indexdef(c.oid)
FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname='desk' AND c.relname IN
  ('fastpath_history_peak_100_v1_all', 'fastpath_history_peak_100_v1_customer');
SELECT pid, relid::regclass, index_relid::regclass, phase
FROM pg_catalog.pg_stat_progress_create_index WHERE relid='desk.alerts'::regclass;
```

With feature workers disabled, exclusive DBA ownership of the change window, no competing DDL, and a confirmed matching invalid index, the owner may issue `DROP INDEX CONCURRENTLY` for **that one schema-qualified invalid index** outside a transaction. Rerun the installer and qualify the new fence. Resolve any foreign or differently defined object with its owner. An interruption after a valid first index is retained requires only the installer rerun. Retain capacity monitoring through repeated builds.

## Promotion and rollback

Before a planned switchover, verify every promotion candidate on the current primary's timeline. Independently fence the former primary and follow the existing Patroni routing and authorization checks. Once the new primary serves SQL, verify it with `--role primary` and route an authenticated smoke request through the new primary. This rechecks role and catalog; the prepromotion standby check supplied the replay-fence evidence. After topology changes, obtain a new manifest from the new primary for future standby verification. Catalog evidence alone cannot establish fencing, ancestry of a divergent timeline, RPO, or the freshness of alerts and authorization data. A failover during the migration or before the standby passed admission requires flat-history workers until the active primary and its new standby pass the full sequence. [Two-site promotion drill](dual-site.md)

For application rollback, turn the flag off and restart **all** workers in both data sites, including standby-site application VMs. Verify broad requests use flat history. The indexes can remain for later reactivation. If their write or disk cost requires removal, repeat the definition checks with the saved manifest, review dependencies, then have the DBA drop the two exact versioned indexes concurrently, one statement at a time, followed by the versioned function with its schema-qualified `history[]` signature and the default `RESTRICT` behavior. A later install requires fresh primary and standby checks. All DDL replicates from the one active primary.

## Qualification evidence

On December 3, 2026, a standard GitHub-hosted Ubuntu runner exercised the shipped migration and the DBA helper on two private PostgreSQL 18.7 clusters connected through physical streaming replication. The test refused a conflicting function and index, canceled a real concurrent index build while it waited for a writer, confirmed that PostgreSQL left the index invalid, and verified explicit recovery. A separate partial-install retry retained the first index's OID and recreated the missing second index. A paused standby, an unreplayed WAL fence, an incorrect receiver timeline and an incorrect role all failed admission. After replay and a fenced promotion the new primary passed read-only catalog verification. The fixture passed in 2.350 seconds. It exercises database recovery and promotion on one host. Real-site Patroni elections, fencing, HTTP routing and latency need separate qualification. [Hosted test and logs](https://github.com/steliosx/alerta-fastpath/actions/runs/47039761117)

To repeat on a disposable Linux host, provide PostgreSQL 18 binaries including `initdb`, `pg_ctl` and `pg_basebackup`. Run as an unprivileged OS user with the Fastpath Python environment. The test uses temporary data directories and private Unix sockets.

```sh
FASTPATH_MIGRATION_LAB=1 FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin \
  python -m unittest -v fastpath_tests.test_indexed_history_deployment
```
