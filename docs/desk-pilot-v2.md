# One wheel for the desk pilot and both optional read paths

This pilot combines the existing desk pilot, the consistent first page of the public alert list and full alert lookup by a duplicate sender's receipt. Its application source is `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`, based on first-page commit `41e5fb6`. Both `FASTPATH_CONSISTENT_FIRST_PAGE` and `FASTPATH_RECEIPT_ID_DETAIL` default to `False`. No index is installed by application startup. [Desk pilot](desk-pilot.md) · [First-page trade-offs](../bench/results/2026-12-03-first-page-plans.md) · [Receipt lookup, DDL and rollback](receipt-id-detail.md)

## Install the qualified artifact

Use a fresh Linux x86-64, glibc 2.34+ environment with CPython 3.12 and PostgreSQL client development headers. The wheel uses the project's existing distribution name and version; identify this build by its SHA-256. Fetch the artifact from the qualification run, then install the pinned dependencies and the verified wheel. Both the install and any subsequent application test should use a disposable database copy.

```sh
git clone https://github.com/steliosx/alerta-fastpath.git
cd alerta-fastpath
git switch --detach bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install --require-hashes --no-deps -r locks/build.txt
python -m pip install --require-hashes --no-deps --no-build-isolation -r locks/runtime.txt -r locks/server.txt
gh run download 47090671248 --repo steliosx/alerta-fastpath --name qualified-desk-pilot-v2 --dir ../desk-pilot-v2-artifact
wheel=../desk-pilot-v2-artifact/alerta_fastpath-9.1.0+fastpath.1-py3-none-any.whl
echo "3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef  $wheel" | sha256sum -c -
python -m pip install --no-index --no-deps "$wheel"
python -m pip check
```

The artifact is retained for 30 days. If it expires, rebuild in the same fresh environment from a clean export of the exact commit above, with the locked build dependencies already installed. The hosted build and an independent laptop build produced identical bytes.

```sh
builddir=$(mktemp -d)
mkdir "$builddir/src" "$builddir/dist"
git archive bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c | tar -xf - -C "$builddir/src"
SOURCE_DATE_EPOCH=1796256000 python -m pip wheel --no-index --no-deps --no-build-isolation --wheel-dir "$builddir/dist" "$builddir/src"
wheel="$builddir/dist/alerta_fastpath-9.1.0+fastpath.1-py3-none-any.whl"
echo "3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef  $wheel" | sha256sum -c -
python -m pip install --no-index --no-deps "$wheel"
```

## Choose the experiment

Use the site configuration file and `alerta.fastpath:create_app()` on the copy. Reuse its ordinary authentication, customer scope and installed Python hooks. Keep the existing `FASTPATH_PAIRED_COUNTS` setting separate. Change one setting at a time, reload the pilot workers and compare the body's alert identities, status/severity counts, tenant visibility and SQL plans.

| Setting | First case to try | Limits to check |
| --- | --- | --- |
| `FASTPATH_CONSISTENT_FIRST_PAGE = True` | First page of `/alerts?sort-by=lastReceiveTime` with live counts | Later pages, unsupported sorts, full raw data and history together, and site-overridden page loaders use the ordinary list path. Profile the actual query under your statement timeout. |
| `FASTPATH_RECEIPT_ID_DETAIL = True` | Full `/alert/<current sender receipt>` or a stale UUID-shaped link, after explicit sparse-index installation | Small tables and ambiguous aliases can be slower; indexes add write and replica cost. Inspect the table, column collations and index definitions first. Short links and custom detail loaders preserve their existing behavior. |

The exact pilot wheel served 360 authenticated full-list requests and 315 full-detail requests across 15 configurations on PostgreSQL 18.7. Independent SQL confirmed tenant-scoped counts, page order, three accepted generic receipts and the stored duplicate parent. Database statement statistics showed each optimization running individually and together. Missing indexes and page/detail loader overrides took the expected fallback while an unrelated enabled path remained active. The artifact includes the wheel, SHA256SUMS and complete qualification JSON. [Qualification report and raw evidence](https://github.com/steliosx/alerta-fastpath/blob/fd116eabb86c3b5f30ffcfea0487545450c4a7ac/bench/results/2026-12-03-desk-pilot-v2.md) · [Verified hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47090671248) · [Download artifact](https://github.com/steliosx/alerta-fastpath/actions/runs/47090671248/artifacts/15711100527)

The combined fixture is a compatibility check with signed synthetic identities on a single C-locale PostgreSQL writer. The standalone studies supply performance curves on their own exact revisions and index layouts. Qualify production site hooks, supported PostgreSQL versions and collation, sustained sender WAL, WAN routing and failover using the intended installation before deployment.

## Check receipt eligibility before a trial

With the qualified wheel installed, save the [preflight script](../scripts/check-receipt-lookup.py) from the guide revision under `scripts/` and run it using the database role and search path used by the application. Set `PGSERVICE` to your existing libpq service name or supply the normal `PGHOST`, `PGPORT`, `PGDATABASE` and `PGUSER` environment. Use your usual password file or credential manager. Fastpath sets its database connection’s search path to `DATABASE_SCHEMA`, which defaults to `public`. For this separate libpq connection, set the same search path in the service configuration or with `PGOPTIONS` as below. Substitute the deployment’s configured schema. Verify the reported database and resolved table before using the result.

```sh
PGOPTIONS='-c search_path=public' python scripts/check-receipt-lookup.py
```

The command runs the installed wheel's actual receipt capability query in a read-only, repeatable-read transaction. It reads catalog metadata and reports the capability SQL checksum, the effective decision, the column collations and the readiness of the named indexes. Exit 0 means the database schema qualifies, 2 means the table or its layout is ineligible, and 1 means the check could not complete. The v2 capability SQL checksum is `7270085e4fa9c06f69feb21c6e4674a6de18184fcb722f8d278e4ce1adf5cd72`. Eligibility is specific to that connection and instant. A role can inspect these catalogs even if it cannot read alert rows. Verify its application privileges separately. The output also shows whether the connected database is in recovery. The request must also use the standard loader, with the feature enabled, to select the sparse path. On an ineligible layout, leaving the receipt option off avoids an extra database check per full-UUID alias miss. The consistent first-page option can still be evaluated separately.

On the laptop, a catalog-only role with no SELECT on alerts correctly distinguished matching indexes, a same-named index with the wrong definition, row security, a missing table and two same-named tables reached through different search paths. A connection failure reported its stage and exit status without including the connection string. [Nine diagnostic outcomes](../bench/results/2026-12-03-receipt-preflight.json)

With PostgreSQL 19 and database-default ID columns, libc C qualified. Libc C.UTF-8 and ICU en-US used the original customer-scoped lookup even with both indexes installed. Explicit C columns worked on fresh test schemas. Across those and the no-index controls, all 75 configurations returned the expected scoped responses. The same wheel also served 1,128 verified requests before and after four planned promotions across two PostgreSQL 16.16 labs. A separate abrupt asynchronous failure lost eight accepted writes during replication gaps. [PostgreSQL 19 locale matrix](https://github.com/steliosx/alerta-fastpath/blob/d3ed1f83d8be16b9a5d6bfd290e92d20728de093/bench/results/2026-12-03-pg19-desk-locales.md) · [Planned promotions](https://github.com/steliosx/alerta-fastpath/blob/ce1edce5deaa3b6005786aa209c8d35c4c315a0a/bench/results/2026-12-03-installed-v2-promotion.md) · [Abrupt failure and redelivery](https://github.com/steliosx/alerta-fastpath/blob/e26c80abdf05c53989e53866240821966e32ce2d/bench/results/2026-12-03-async-receipt-loss.md)
