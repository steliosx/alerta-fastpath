# An ordering index for desks opening old acknowledged alerts

On a desk scoped to a single customer, the first page of older acknowledged alerts fell from **34.30 to 1.98 ms on PostgreSQL 18.7** and **38.05 to 2.77 ms on PostgreSQL 19.0**. This comparison kept both a global ordering index and the same status-specific ordering index on the control and candidate. Small-customer desks saw similar gains. Subsequent pages and the recent open queue were already fast with their existing global index. [Hosted qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47060050403)

For this workload, opt into the status field when old ACKs regularly appear far below recent receipts. The extra index cost approximately 8.27 MiB on 100,000 fixture alerts and 5.6–6.2% more WAL in the synthetic sender workload. A severity option also qualified, though with the existing global ordering index, enabling the predicate added little observed benefit once a severity composite was present. The field setting defaults to empty. [Deployment and rollback](../../docs/operator-queue.md#single-customer-queues-filtered-by-status-or-severity)

## HTTP responses

All entries are median completed HTTP milliseconds for page size 10, control → candidate, with eight samples per pass and two counterbalanced passes per case and engine. Each installed wheel received the same authenticated requests against a fresh clone. The global index used `(last_receive_time DESC,id DESC)`; each composite used `(customer,field,last_receive_time DESC,id DESC)` for the stated field.

| Actual indexes | Desk and request | PG 18.7 | PG 19.0 |
| --- | --- | ---: | ---: |
| Global only | Small, critical, first page | 4.25 → 4.22 | 5.83 → 5.68 |
| Global only | Small, critical, second page | 4.47 → 4.57 | 6.03 → 5.85 |
| Global + status | Large, old ACK, first page | 34.30 → 1.98 | 38.05 → 2.77 |
| Global + status | Small, old ACK, first page | 33.51 → 1.88 | 37.39 → 2.65 |
| Global + status | Large, old ACK, second page | 2.09 → 2.00 | 2.76 → 2.76 |
| Global + status | Large, open, first page | 1.93 → 2.03 | 2.73 → 2.70 |
| Global + severity | Small, critical, first page | 1.97 → 1.89 | 2.79 → 2.66 |
| Global + severity | Large, normal, first page | 1.88 → 1.97 | 2.79 → 2.74 |
| Global + both composites | Large, old ACK, first page | 33.59 → 1.87 | 38.36 → 2.72 |

The 60%-of-table large customer and 10% small customer shared 70% of the total rows in a third authorized desk. The oldest tenth of receipt times contained all acknowledged alerts, so a global descending scan could travel far before returning the first page. Many rows shared a receipt time, making the ID tie-breaker significant. The rare critical filter matched approximately one in 103 source alerts. Profiles, layout choices and timings from these two hosted workers describe this distribution. High concurrency, arbitrary tenant sizes and production tail latency require a site-specific test.

## Sender and storage costs

Each measurement created 40 generic and 40 Zabbix alerts, then sent one duplicate to each. All writes were authenticated, and the driver validated the persisted IDs, customer, duplicate counts and each returned receipt's uniqueness. Each arm began the 160-write interval with a checkpoint and captured the change in WAL insertion position. Results below are medians of four equal write intervals per layout, spanning both wheels and the two passes. Random receipt and alert IDs give individual runs somewhat different index page touches.

| Indexes | PG 18.7 WAL bytes | PG 19.0 WAL bytes | Additional index space above global |
| --- | ---: | ---: | ---: |
| Global | 866,264 | 882,700 | — |
| Global + status | 914,472 (+5.6%) | 937,136 (+6.2%) | 8.27 MiB |
| Global + severity | 919,476 (+6.1%) | 937,588 (+6.2%) | 8.27 MiB |
| Global + both | 958,012 (+10.6%) | 991,768 (+12.4%) | 16.55 MiB |

The global index itself occupied 6.52 MiB. The status-index-only addition kept per-receiver HTTP medians near 3.0 ms on the PG18 worker and 4.5–4.7 ms on the PG19 worker. The total WAL measure includes index maintenance, heap changes, full-page images and ancillary writes. The index-size measurement followed the requests and scoped mutation probes. No standby or concurrent saturation workload ran in this trial.

## Scope, index admission and continuation checks

The full comparison completed 6,912 authenticated queue reads and 5,120 authenticated sender writes over 32 fresh databases. For each filtered page, an independent SQL oracle checked ordered IDs and tenant, filter value and lookahead. The first response in every case contributed its entire projected alerts and lookahead to a digest; all arms on both engines agreed. One real continuation per tested field and arm followed a committed tenant transfer, field change, receipt beyond the cutoff, and deletion. The second page had to match a fresh oracle against the original seek tuple and its current membership. Reusing the cursor under a different scoped token or with a different filter returned HTTP 400 on all 64 probes for each condition.

At startup each requested field needs its corresponding full B-tree. The serving process and an independent application instance both reported the expected admitted fields. The benchmark then captured the actual query and checked that only an admitted single-customer field received the extra equality and that every scoped path retained the original authorization predicate and bindings. A full status index could enable only status; the global index alone admitted neither field. With both composite indexes present, the candidate separately verified an empty request list and each single-field configuration. Fourteen catalog controls covered missing, global, partial, expression, wrong order, collation, comparison class, binary-compatible alternative input type and valid forward/reverse layouts. The existing unfiltered multi-customer admission also ran against the same catalog fixtures. Site-defined visibility is separately covered by the focused unit suite.

This qualification used the installed control wheel from `981e7fe3a5019eed14af5e8c56e6bf3b564c996e` and candidate wheel from `aea59a1406dc06f92dcb033de2ce33dd7634fd5c`. Each runner built both wheels from those exact commits, installed them in separate private roots, and checked the serving import path. Worker settings were one Gunicorn process, four threads and a four-connection native pool. Startup checks read the catalogs once per configured field. The application does not build indexes or query catalogs for each page.

The [pinned manual workflow](https://github.com/steliosx/alerta-fastpath/tree/d088f06e2ed59e687be76334f073a65e5e1c1e9d) runs a 3,000-row smoke followed by the full 100,000-row matrix. On a disposable host with locked application dependencies, both commits available, PostgreSQL tools and PgBouncer installed, run `FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin python -I bench/filtered_queue_admission.py --disposable-local`. Add `--smoke` for the smaller fixture. Each compressed measurement includes all timings, admission results, synthetic receipt counts, startup/continuation checks and built-wheel digests. Verify either file with `python bench/summarize_filtered_admission.py <file>`. [PG 18.7 full record](2026-12-03-filtered-admission-pg18.json.gz) · [PG 19.0 full record](2026-12-03-filtered-admission-pg19.json.gz)
