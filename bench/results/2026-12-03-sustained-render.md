# Sustained history reads with two active senders

On one hosted worker at a fixed 40 requests per second, the renderer lowered p99 for both 1,000-event desk pages and both senders in every one of four counterbalanced pairs. Across 12,800 scheduled requests, every offer completed and every history response and receiver state passed its integrity checks. Administrator p99 went from 66.1 to 57.1 ms and tenant p99 from 69.5 to 59.5 ms. This adds a sustained mixed-load result to the earlier, more variable single-endpoint trials. [Prior tests on three runners](2026-12-03-history-rendering.md)

## Responses at the same offered rate

Figures are milliseconds, control → renderer. Each endpoint had the same number of completed requests per arm.

| Endpoint | Completed per arm | p50 | p95 | p99 | p99 with dispatch delay | Maximum |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Administrator history | 1,280 | 45.0 → 34.6 | 63.2 → 52.5 | 66.1 → 57.1 | 66.2 → 57.2 | 69.8 → 59.8 |
| Acme history | 1,280 | 47.3 → 36.6 | 66.0 → 54.6 | 69.5 → 59.5 | 69.7 → 59.7 | 73.3 → 63.7 |
| Zabbix duplicates | 1,920 | 14.4 → 10.4 | 36.3 → 22.7 | 54.7 → 38.6 | 54.8 → 38.7 | 64.5 → 45.3 |
| Generic duplicates | 1,920 | 14.2 → 9.9 | 36.3 → 22.7 | 53.8 → 38.7 | 53.9 → 38.7 | 62.8 → 44.6 |

| Endpoint p99 | Pair 1 | Pair 2 | Pair 3 | Pair 4 |
| --- | ---: | ---: | ---: | ---: |
| Administrator history | 65.4 → 54.1 | 65.9 → 52.5 | 66.5 → 54.6 | 65.1 → 58.8 |
| Acme history | 69.0 → 57.6 | 69.5 → 56.2 | 69.4 → 58.2 | 69.6 → 60.8 |
| Zabbix duplicates | 54.7 → 38.6 | 54.7 → 36.4 | 57.5 → 38.3 | 53.6 → 43.3 |
| Generic duplicates | 53.4 → 38.4 | 55.8 → 36.7 | 54.1 → 38.2 | 53.8 → 43.1 |

The serving worker consumed 117.92 → 86.69 CPU-seconds for the same 6,400 completed requests, or 18.43 → 13.55 ms of worker CPU per request (26.5% less). Admin and tenant responses were 441,969 and 443,716 bytes respectively on both versions. PostgreSQL 16.16 confirmed 7,680 timed duplicates plus the 16 warm-up duplicates across the eight fresh clones. All four endpoints admitted every scheduled request on both arms, so throughput was fixed by the offered load. Saturation capacity, cross-site traffic and site-defined Python hooks require separate trials. The four ordered pairs share one hosted machine; runner-to-runner variation remains part of a deployment p99 decision.

## Workload and integrity checks

A standard GitHub-hosted Ubuntu 24.04 runner built each wheel from its exact source. A single Gunicorn worker with four threads and four native PostgreSQL pool connections served all four lanes over authenticated loopback HTTP. Both versions used the indexed history route and the same optional migration. The fixture seeded 100,000 mixed-tenant alerts and two additional receiver parents, each with 100 history entries. Every phase started a fresh worker on a fresh physical clone of the same database. Each arm warmed the same four paths before measurement. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47046004657)

Each 40-second phase offered eight 1,000-event history requests per second to each of two desks (administrator and customer Acme) and twelve duplicate events per second to each of two authenticated receivers (generic and Zabbix, customer East). A lane allowed one in-flight request. If it was still busy when another slot fell due, the client recorded the missed slot and continued at the next scheduled time. There was no catch-up burst. Four pairs started in control–candidate, candidate–control, candidate–control and control–candidate order. Both arms saw 6,400 planned requests across four phases.

The fixture checked every history body against its scope-specific, SQL-validated membership/order and byte digest. For each accepted receiver event it checked customer, parent, duplicate count and receipt uniqueness, and for Zabbix it also checked the event ID. At phase end PostgreSQL had to retain the final receipt, exact number of duplicates, unchanged 100-entry history digest and parent count. Receiver histories were deliberately older than the measured desk windows so a write could not legitimately shift either expected page.

Wire time runs from request to the last response byte. The reported dispatch-adjusted value adds the observed launch delay for that scheduled slot. Both exclude client-side JSON or hash verification after receipt. A missed offer has no latency sample. Worker CPU sums Linux user and system CPU of the Gunicorn serving child across all four threads. It excludes PostgreSQL, the client, the Gunicorn master and network peers. The raw record preserves per-offer successes, errors and the gaps left by missed slots. Comparisons use nearest-rank percentiles within an endpoint.

## Reproduce

Check out the [exact benchmark fixture](https://github.com/steliosx/alerta-fastpath/tree/bdf0b2fc4b8778e25efb29cceb32849a2f4cb1f7) with both product commits present. The control is `b8bd741adaecc9a5a2874ee0d7c83933a8f73173` and the renderer is `5f786bb0cd919f035605cab291843952f4aef1bd`. With Python 3.12 and PostgreSQL 16 tools installed on disposable Linux, run the following commands.

```sh
python -m venv .venv
. .venv/bin/activate
bash scripts/install-locked.sh
FASTPATH_PG_BINDIR=/usr/lib/postgresql/16/bin python bench/sustained_render.py --disposable-local > sustained.json
```

Wheel hashes, database version, history response digests, timings and worker tick counts are in the [raw result](2026-12-03-sustained-render.json.gz). From the evidence checkout, run `python bench/summarize_sustained_render.py bench/results/2026-12-03-sustained-render.json.gz` to validate the published sample and regenerate per-round and pooled distributions.
