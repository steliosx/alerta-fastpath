# Installed desk pilot v2 qualification

One installation of `alerta_fastpath-9.1.0+fastpath.1-py3-none-any.whl` served the full list and alert detail routes under all four combinations of `FASTPATH_CONSISTENT_FIRST_PAGE` and `FASTPATH_RECEIPT_ID_DETAIL`. A standard GitHub runner used CPython 3.12 and PostgreSQL 18.7. The 214,087-byte wheel has SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. The retrieved artifact and an independent clean-source build on the laptop matched byte for byte. [Exact CI run](https://github.com/steliosx/alerta-fastpath/actions/runs/47090671248) · [Download the exact wheel and evidence](https://github.com/steliosx/alerta-fastpath/actions/runs/47090671248/artifacts/15711100527) · [Persistent qualification JSON](2026-12-03-desk-pilot-v2.json.gz)

| Identity | Qualified value |
| --- | --- |
| Product commit | `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` |
| Product root Git tree | `10f9234fbd0113ec411fafca85421235851359e4` |
| Packaged application source tree, `alerta/` | `1ef53af9ea74b6b80ea0b3d91298db55f14fb31a` |
| Exact qualification driver | `8338df9b4f937cfae5e1389ebfb3cfcf0b0787b3` |
| Upstream receipt-case fixture | `57f8ef8b1da6a9a11a818c750356c7e4d2f17a77` |
| GitHub artifact ZIP SHA-256 | `c5ac343f562dd03e19399654d298216fc949568cdb2abc23f67a970ed3b702c2` |
| Artifact expiry reported by GitHub | January 2, 2027 at 10:55:52 UTC |

## Public route and database evidence

Fifteen configurations served 360 list requests and 315 detail requests on 1,016 synthetic parent alerts. The standard configurations covered both flags off, each flag individually and both flags enabled, on clones with no sparse indexes and with the two exact concurrently installed sparse indexes. On the indexed clone we also tried a page-loader override, a detail-loader override and both overrides together, each with both flags off and both on. One further configuration enabled both flags alongside the existing paired-counts optimization.

Each worker verified its distribution's installed wheel digest, recorded the SHA-256 of the five loaded application modules and checked the settings reported by its real factory. All shared the same installation. PostgreSQL supplied statement counts after each request. The harness left the standard database methods untouched when checking their admission. Dedicated site-compatibility workers installed only the stated site loader overrides.

| Configuration with sparse indexes | First page, sorted by receipt time | Full GET by a unique current receipt |
| --- | --- | --- |
| Both flags off | Separate counts and page reads | Primary lookup, then regex |
| First-page flag only | One combined statement | Primary lookup, then regex |
| Receipt flag only | Separate counts and page reads | Primary lookup, then sparse probe |
| Both flags on | One combined statement | Primary lookup, then sparse probe |
| Both on, site page loader | Separate counts and site-redacted page | Primary lookup, then sparse probe |
| Both on, site detail loader | One combined statement | Primary lookup, then site-redacted regex lookup |
| Both on, both site overrides | Separate counts and site-redacted page | Primary lookup, then site-redacted regex lookup |

With receipt lookup enabled but the indexes absent, statement evidence showed primary lookup, capability probe and ordinary regex fallback. With eligible indexes and both flags on, an ambiguous receipt still used the regex after the probe, while a short UUID prefix used only the ordinary regex. A canonical primary hit used its existing primary lookup. Across all requests the database observed 80 ordinary combined list statements, 16 paired combined statements, 264 separate page reads, 256 ordinary separate count statements, eight paired separate count statements, 90 receipt probes, 255 primary lookups and 218 legacy regex reads.

The list oracle compared ordered page IDs and both count distributions with independent scoped SQL. It checked complete JSON across configurations, including raw-data and history flags, page two, empty queries and east/west/empty/admin visibility. The empty response's clock-derived `lastTime` was checked against the request interval before normalization. The detail oracle compared entire JSON responses, including fixed request trace IDs on 404s. It checked live and superseded receipts, foreign visibility, primary precedence, uppercase and continued IDs, a short UUID prefix and two distinct ambiguous parents. Ambiguous winners were compared across options within a given layout. The stock SQL leaves the winner unordered. Output from genuine site redactions was compared separately from ordinary content.

Three authenticated generic POST requests created one alert and two duplicates. The newest and immediately previous identifiers were rerun in each configuration, and independent SQL confirmed the original parent, newest identifier and duplicate count.

## Reproduce

Use a fresh clone of this repository, Linux x86-64, CPython 3.12, PostgreSQL 18 tools with `pg_stat_statements`, and PgBouncer available on PATH. Use an unprivileged OS account and a private empty directory. The fixture creates a private socket-only PostgreSQL instance and uses loopback Gunicorn workers. Both application settings default to false. Earlier individual benchmarks supply their own performance and deployment data; this is functional qualification on a single writer.

```sh
git switch --detach 8338df9b4f937cfae5e1389ebfb3cfcf0b0787b3
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
rig=$(mktemp -d)
bash bench/pilot_v2/build.sh "$rig"
(cd "$rig/download" && sha256sum -c SHA256SUMS)
```

The binary, its SHA256SUMS file and the raw report were uploaded together. On this evidence branch, `python3 bench/pilot_v2/summary.py bench/results/2026-12-03-desk-pilot-v2.json.gz --wheel /path/to/alerta_fastpath-9.1.0+fastpath.1-py3-none-any.whl` verifies the layout/flag matrix and wheel and prints the aggregate route counts. The checkout's offline suite also discovered 143 tests and skipped nine optional integration cases. The hosted experiment did not exercise cross-site failover, sustained workload performance, real site credentials or third-party production hooks.
