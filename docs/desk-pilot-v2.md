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
