# Choosing full alerts by urgency and latest receipt

**For an open-only desk where most alerts are closed, first test a single partial PostgreSQL index on customer.** It let the existing Fastpath route serve the complete admin page in 2.90 ms instead of 110.19 ms on the same hosted runner. An unfiltered busy desk has a different bottleneck. Its strongest query result came from per-label index probes matched to the caller’s scope. A generic switch for that query would make several other desks slower.

The three experiments below use Fastpath at `35767df`. “Stock” identifies its unmodified selector or PostgreSQL index layout within each comparison. For sites that run the upstream Python server, see the [official Alerta 9.1.0 wheel trial at both 0.235% and 25.10% open](2026-12-03-upstream-open-customer.md).

## One small index for an open-only desk

The third trial compared the following exact index definition to the unmodified layout, a wider partial index and the two-index partial layout on isolated clones.

```sql
CREATE INDEX lab_open_customer ON alerts (customer) WHERE status = 'open';
```

With 235 of 100,135 alerts open, this index was **16 KiB**. Existing full HTTP p50 fell from 110.19 to 2.90 ms for admin, 109.33 to 2.71 ms for east, 70.11 to 2.69 ms for joint tenants, and 107.19 to 3.22 ms for east’s second page of up to 50 alerts with raw data and history. The wider customer/severity/time/ID partial index delivered similar reads. After 1,204 alert status flips increased the open population to 1,437, shipped admin HTTP was still 4.95 ms, versus 108.63 ms on the baseline. That second comparison used ten fresh HTTP reads per scope.

| Writes to 1,204 parents after a checkpoint | Stock indexes | Open-customer index | Open customer/severity/time/ID index |
|---|---:|---:|---:|
| Receipt time/severity update, WAL | 13,693,256 bytes | 13,695,152 bytes | 18,510,080 bytes |
| Receipt time/severity update, HOT updates | 742 | 742 | 2 |
| Actual status changes, WAL | 14,476,408 bytes | 19,411,016 bytes | 19,664,296 bytes |
| Actual status changes, HOT updates | 745 | 0 | 0 |

The single customer key leaves receipt time and severity eligible for PostgreSQL’s heap-only update optimization. All partial indexes include status in their predicate, and changing that status incurred a real write penalty. Measure the fraction open during incidents, the distribution by customer and the ratio of ordinary receipt writes to status transitions before adopting this index. Compare the complete authenticated response, its page query, and two separate write blocks. These absolute timings apply only to the measured hosts. [Single-index and burst evidence](2026-12-03-urgency-sort-minimal-open.json.gz) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47069429995)

## First-page performance at 100k

The appropriate index depends on who reads a page. In the common-open fixture with both indexes, selecting a busy tenant’s first ten complete alerts through per-label probes took 1.25 ms, down from 38.60 ms using the shipped query. Full HTTP fell from 87.79 to 51.14 ms. Most of the remaining request time was outside page selection. A quiet tenant already completed in 3.94 ms using the shipped query and the tenant index. Its gain from changing the query was less than a millisecond.

| Layout and desk | Shipped HTTP p50 | Narrow-ID HTTP p50 | Per-label HTTP p50 | Buffers, shipped → per-label |
|---|---:|---:|---:|---:|
| No added index, admin | 95.53 ms | 79.79 ms | 534.14 ms | 11,140 → 166,720 |
| No added index, joint tenants | 97.00 ms | 81.12 ms | 956.14 ms | 11,140 → 333,400 |
| Tenant index, busy east | 88.99 ms | 65.69 ms | 52.06 ms | 11,140 → 89 |
| Tenant index, quiet tenant | 3.92 ms | 3.25 ms | 3.14 ms | 928 → 86 |
| Global index, admin | 92.50 ms | 64.83 ms | 51.89 ms | 11,140 → 87 |
| Global index, quiet tenant | 55.96 ms | 55.88 ms | 141.68 ms | 11,112 → 99,387 |
| Both indexes, joint tenants | 92.87 ms | 71.14 ms | 52.75 ms | 11,140 → 136 |
| Both, busy east page two with 50 open full-history/raw rows | 88.68 ms | 76.05 ms | 53.04 ms | 11,140 → 1,677 |

Separating index and query effects matters. Installing both indexes alone took admin HTTP from 95.53 to 90.87 ms. Running the probes on that indexed layout then took it to 50.89 ms. The strong improvement for a quiet tenant came primarily from installing the tenant index. With only a global index, PostgreSQL fetched roughly 6,561 entries per label across 15 labels for that same quiet user. Without either added index the joint page required 30 per-domain sorts. The narrow form reduced the planned width of a wide-page sort from 821 to 52 bytes, but it still had to read eligible rows.

The tenant index occupied 8.23 MiB and the global index 7.55 MiB. Updating 1,204 receipts after a checkpoint generated 19.17 MB of whole-cluster WAL on the original layout, 25.56 MB with the tenant index, 25.63 MB with the global index, and 32.22 MB with both. These are single update blocks on matched clones, including full-page images. Index build times were about 70–104 ms on this hosted run. [Full comparison and plans](2026-12-03-urgency-sort.json.gz) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47067560694)

## Sparse open-alert queues

A second runner made 100 of 100,000 ordinary alerts open, alongside 135 open correctness fixtures. It then updated 7,692 heap rows after index creation. Under this distribution, large general-purpose indexes did little for the shipped broad open-only queries. Two partial indexes on open status, one global and one customer-first, occupied only 32 KiB each. They accelerated the existing query and its ordinary exact counts.

| Shipped open-only HTTP p50 | Stock indexes | Both general-purpose sort indexes | Both open-only sort indexes |
|---|---:|---:|---:|
| Admin, first 10 | 71.14 ms | 77.07 ms | 2.77 ms |
| Busy east, first 10 | 77.06 ms | 75.74 ms | 2.55 ms |
| Joint tenants, first 10 | 52.18 ms | 54.94 ms | 2.58 ms |
| Quiet tenant, first 10 | 76.42 ms | 2.96 ms | 2.05 ms |
| Busy east, page two with history/raw | 77.06 ms | 80.81 ms | 3.23 ms |

With the partial pair, full admin HTTP was 2.77 ms shipped versus 2.92 ms through per-label probes. With both general-purpose indexes it was 77.07 versus 108.91 ms. A readiness check that only confirms index names or column order would miss this selectivity difference. An unfiltered busy-east request could use the full probe indexes (103.02 → 58.76 ms), while the partial pair offered it no eligible access path (104.06 → 638.23 ms). Additional fixtures specifically placed a tie across the page-one boundary or entirely before page two. The fallback ran only when the requested rows touched that tie. [Rare-open timings and plans](2026-12-03-urgency-sort-rare-open.json.gz) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47068521377)

## Workload and semantics

The installed Alerta Fastpath wheel at `35767df59ecd38c1d57f2e48ee55a97773fe0cc8` served authenticated `GET /alerts?sort-by=severity&sort-by=lastReceiveTime`. This is the legacy full alert list. It groups exact severities and statuses for the totals separately from selecting and serializing the full page. The experiment changes only the page selection function in its disposable WSGI fixture. The counts, access decorator, query parser, model, switch, timestamp and JSON serializer are the shipped implementations. The “wide” request also requests complete history and raw payload.

The shipped page joins alerts to the current alarm model’s labels and sorts by their numeric rank, ascending, followed by receipt time, descending. Labels with identical rank must interleave by time. Imported strings absent from the configured map cannot join a page, but the independent aggregates still count them. When every eligible label is unranked, the shipped empty page reports total zero even though the severity/status distributions contain those imported rows. An empty matching page has its own legacy response shape, including a request-time field. The oracle compares that live field by shape and compares all other full response values.

The narrow-ID form sorts only the matching IDs, ranks and timestamps before fetching the selected complete alerts from the same statement snapshot. The lateral form probes up to (page × page size + 1) rows for each configured label and each distinct permitted customer, then merges these candidates. All eligible IDs for any requested position are among those per-domain prefixes. Both forms apply the original authorization/filter predicate inside selection and again on fetching the final rows. The lab admits only the shipped unfiltered or exact-status predicate, built-in order, bounded page sizes, integral configured ranks and supplied customer membership. Other requests use the original query. The variants carry full alert data only for the selected rows.

When both rank and timestamp tie, the original query supplies no contractual ID tiebreaker. An internal ID sort helps find the requested window. If any requested row ties on both public keys, including its predecessor or successor just outside the page, the prototype invokes the original query unchanged. Cross-version stable membership for tied pages would require an explicit API-level tiebreaker. Concurrent changes can also affect offset pagination in either implementation. The benchmark does not promise a frozen multi-page view.

## Reproduce

Use a disposable machine with Python 3.12 and PostgreSQL 18 binaries. Set `FASTPATH_PG_BINDIR`, then run `bash bench/urgency_sort/run.sh /tmp/urgency.json` and `python bench/urgency_sort/summarize.py /tmp/urgency.json`. The original matrix is at harness commit `7d33144`, the dirty rare-open comparison is at `fdf083e`, and the single-index/burst trial is at `ccbadbd`. All HTTP in the fixture is loopback. It builds a fresh wheel using the project’s hash locks, owns its database cluster, and creates each alternative index only on a fresh physical clone.

The common-open fixture has 100,081 synthetic alerts with scoped users, unknown import strings, default equal-rank aliases, two additional priority labels with equal rank, a repeated scope member, future/NULL receipt times and explicit timestamp ties. The candidate must agree with an independent eligibility/order oracle and the original response, including scope, pages, totals, full alert fields and optional raw/history. Each cell visits the three methods in all six permutations on the same index layout and worker. Aggregate HTTP durations and instrumented page-call durations are recorded separately. Separate EXPLAIN ANALYZE probes record actual plan rows, loops, widths, sort types and buffers. This is a warm single-host, single-request-at-a-time comparison.
