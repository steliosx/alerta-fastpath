# PostgreSQL 19 collations and the installed desk pilot

The full desk list and full alert detail passed on PostgreSQL 19.0 with libc C, libc C.UTF-8 and ICU en-US. **With inherited ID columns, only libc C selected the optional sparse receipt lookup.** On the other two databases the application returned the same customer-scoped bodies using the existing regex lookup, even with both named indexes installed. The first-page optimization worked with each locale. [Hosted qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47097085255)

| Database provider and locale | `id` and `last_receive_id` | Indexed lookup of latest duplicate UUID | Eligible first page |
| --- | --- | --- | --- |
| libc C | Database default | Primary probe + sparse lookup | One combined statement |
| libc C.UTF-8 | Database default | Primary probe + sparse eligibility check + scoped regex | One combined statement |
| ICU en-US | Database default | Primary probe + sparse eligibility check + scoped regex | One combined statement |
| libc C.UTF-8 | Explicit `pg_catalog."C"` | Primary probe + sparse lookup | One combined statement |
| ICU en-US | Explicit `pg_catalog."C"` | Primary probe + sparse lookup | One combined statement |

The table shows the standard loader with both options enabled and both matching indexes valid. Missing indexes caused fallback in all five profiles. With the receipt option disabled or a site-defined detail loader installed, the standard capability query was skipped. A successful canonical primary hit took its existing primary-only path. The ICU databases recorded `datlocale=en-US` and `datcollversion=153.121`, with `datcollate` and `datctype` both `C.UTF-8`. These results cover this deterministic ICU collation and this fixture’s identifier cases.

Each of the 75 worker configurations completed 24 scoped list requests and 21 full detail requests, totaling 1,800 lists and 1,575 static details. Another 225 authenticated writes persisted exactly once per request on their transient parent. All 75 latest receipt links returned 200, while all 75 superseded links and all 75 foreign-tenant requests returned 404. These additional checks are separate from the three bootstrap writes per locale. The independent reducer verifies every observed list/detail SQL shape and all recorded write/readback summaries. [Five compressed raw reports](2026-12-03-pg19-desk-locales/) · [Offline reducer](../pilot_v2/audit_locales.py)

## What a desk operator can check

If pasting a sender’s latest receipt is slow, first identify how the two ID columns compare text. Database encoding alone cannot answer this. Run these read-only queries on the target database using the application's schema search path.

```sql
SELECT current_database(), datlocprovider, datcollate, datctype, datlocale, datcollversion
FROM pg_catalog.pg_database WHERE datname = current_database();

SELECT a.attname, n.nspname AS collation_schema, c.collname, c.collprovider, c.collisdeterministic
FROM pg_catalog.pg_attribute AS a
JOIN pg_catalog.pg_collation AS c ON c.oid = a.attcollation
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.collnamespace
WHERE a.attrelid = 'alerts'::regclass AND a.attname IN ('id', 'last_receive_id');
```

On PostgreSQL 19, `c` in the database provider column means libc and `i` means ICU. A column named `default` inherits the database setting. Check both sparse index definitions, catalog validity, readiness and the service's other eligibility conditions before enabling the receipt option. On an ineligible schema the additional capability query precedes the original customer-scoped regex for a full receipt UUID. Keeping the receipt option off on that deployment avoids this work. The first-page setting can be evaluated separately. [Pilot receipt operator guide](../../docs/receipt-id-detail.md) · [Exact optional index definitions](../../sql/receipt-detail-indexes.sql)

Use the alert's stable primary ID for durable links in tickets. A new duplicate supersedes the previous sender receipt. Exercise current, stale, foreign-tenant, ambiguous and site-specific identifiers on a disposable copy before enabling the flag. The explicit C columns in this trial were declared on empty lab tables. Altering columns in an existing database requires a separate review of its collation semantics, locking, index rebuilds, dependents and replication.

## Evidence and reproduction

The package was `alerta-fastpath` from product `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`, 214,087 bytes, SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. One Ubuntu 24.04 hosted machine ran PostgreSQL `19.0-2.pgdg24.04+1` and CPython 3.12.16. The derived harness used `abe02459e16ce06a0f4cb18e9515f5b8de36e954`. The package's executed receipt capability SQL had SHA-256 `7270085e4fa9c06f69feb21c6e4674a6de18184fcb722f8d278e4ce1adf5cd72`. [Qualification source](https://github.com/steliosx/alerta-fastpath/tree/abe02459e16ce06a0f4cb18e9515f5b8de36e954/bench/pilot_v2) · [Product source](https://github.com/steliosx/alerta-fastpath/tree/bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c)

The standard and site-adapted workers used the same installed wheel. Every worker reported its wheel SHA-256 and independently checked five loaded Python modules against the pinned source. With each database locale, the harness cloned a 1,016-parent seed into index-present and index-absent layouts. A public authenticated request and scoped SQL oracle checked every list’s order, counts and selected fields. Every matched full detail was checked against the selected SQL row and compared as a whole JSON body across eligible flag combinations. The only normalized list field was the timestamp on an empty page, after checking it against the request interval. An ambiguous alert may have more than one valid legacy winner. The cross-flag comparison keeps ambiguous results within the same index layout.

The 15 worker configurations per locale include all four first-page and receipt flag combinations on both layouts. On the indexed layout the fixture additionally exercises paired counts and site-defined list or detail loaders. Each worker sent three fresh receipts through the authenticated single-alert endpoint and verified the parent, customer, current receipt, increasing duplicate count and retained history with independent committed reads after each write. It then opened the latest receipt, superseded receipt, and latest receipt under a foreign customer's key. These are correctness and SQL-routing observations. The fixture measures neither operator latency nor migration cost.

To reproduce, check out the harness revision above and use an unprivileged account on a disposable machine with Git, Python 3.12, PostgreSQL 19.0 with pg_stat_statements, libc C and C.UTF-8, ICU en-US, and PgBouncer installed. Set `FASTPATH_PG_BINDIR` to that PostgreSQL installation. The build uses the repository's hash-locked dependencies and checks the exact wheel SHA-256 and byte length. The hosted workflow records its Debian package version.

```sh
trial=$(mktemp -d)
bash bench/pilot_v2/build.sh "$trial"
```

To audit the archived results offline from the evidence revision with Python's standard library, run the reducer.

```sh
python3 bench/pilot_v2/audit_locales.py bench/results/2026-12-03-pg19-desk-locales
```
