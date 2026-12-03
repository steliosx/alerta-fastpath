# Let queue rows refresh while an exact badge is still loading

**Dispatch the compact row request separately when a desk refreshes its exact counts periodically.** With the same eight HTTP slots, the broad desk completed all 384 scheduled row refreshes with independent badges, up from 336 with sequential badges. All 48 broad counts completed in each policy. Every broad count was still outstanding at that tab’s next scheduled refresh. With independent requests, all 48 of those next reads ran while the count was still in flight. [Hosted forward and reverse jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47100355719)

## What changed on the desk

Eight authenticated tabs alternated between customers with 600,000 and 10,000 visible alerts. They offered 96 row refreshes/s in total. Each tab offered a row refresh every 83.3 ms and scheduled an exact badge every eighth offer where applicable. Both runners visited each policy twice, reversing order between visits. Each tenant therefore had 384 offers per policy. The bounds below are the ranges of the four per-visit p95s for successful row availability, measured from the scheduled offer to receipt and validation.

| Policy | Broad rows completed | Broad row p95 | Quiet rows completed | Quiet row p95 | Exact broad / quiet badges completed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sequential badge after every eighth row | 336 / 384 | 2.5–3.3 ms | 384 / 384 | 2.4–3.5 ms | 48 / 48 |
| Independent badge every eighth offer | 384 / 384 | 2.5–3.7 ms | 384 / 384 | 2.7–4.0 ms | 48 / 48 |
| Rows only | 384 / 384 | 2.5–3.3 ms | 384 / 384 | 2.4–3.3 ms | 0 / 0 |

A broad badge still took 88–132 ms at p95 in the independent policy. The row became available while the count ran. Quiet badge p95 was 4–8 ms. The sequential policy made the tab wait for its badge before accepting its next refresh. The independent policy kept at most one outstanding row per tab and one badge for the same tab and filter, and capped outstanding badges globally at two. Both request kinds shared a single eight-thread client executor. The application also kept the same eight handler slots and eight native PostgreSQL pool slots. The observed peak was four active HTTP operations and two concurrent badge requests. Every scheduled badge was admitted in this workload, so it does not measure behavior when the badge limit defers work.

## Handling an operator who changes filters

The synthetic desk attached its tab, tenant, cutoff and current filter generation to each request. Changing a tab’s filter incremented the generation and cleared that tab’s displayed rows and badge. Before displaying a verified response, the client checked that it still belonged to the current generation. The generation matters if the operator switches away from a filter and comes back before its first response arrives.

In both jobs we held the identity and validated result of a real exact count, then tried to apply it after switching filters. The fixture rejected it. It rejected the same result again after switching back to the original cutoff, then accepted a newly fetched count. During the timed refreshes, all 96 independent badges belonged to the current generation when they returned. The controlled replay exercised the stale-response case. The fixture uses fixed per-tab principals and a small in-memory display model. Browser code should also invalidate on principal or other filter changes and show when an accepted badge was fetched. A compact row and a separately fetched badge can observe different committed database states. [Previous freshness and count-cadence controls](2026-12-03-operator-queue-count-cadence.md)

## What was verified

The two jobs offered 2,304 row refreshes. All 2,256 dispatched reads returned the ten expected records, in order, for the correct tenant and cutoff. The remaining 48 offers were skipped by the sequential policy while its broad tab was busy. PostgreSQL recorded precisely 2,256 compact-page and 192 exact-count statements. Each run checked both UTC cutoffs against direct SQL, changed one older quiet alert from open to acknowledged, verified the new counts, then restored its status before the timed runs. The status change did not alter the current ten-row page.

This is a client benchmark of two-second arrival windows on a stable, indexed, one-million-row PostgreSQL 18.7 database with local HTTP. It measures when checked data could be displayed. It does not measure painting in a browser, sustained overload or badge fairness across many operators. Where exact totals must be from the same snapshot as the rows, use the coherent full-page endpoint.

| Original compressed evidence | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward order](2026-12-03-independent-badges-forward.json.gz) | 32,717 | `8c084772a94ce86c5802268f8b79d8d6b1225e5746d8064e145b0118952b1a57` |
| [Reverse order](2026-12-03-independent-badges-reverse.json.gz) | 32,597 | `4a2b48141414023384b8f8f65a62118fbb909407464d10770a411b43b510ed1c` |

Both jobs installed the same `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` application wheel, SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. The independent audit reconstructs the expected rows, checks stale-result decisions, matches scheduled and dispatched work to the actual SQL calls and recomputes overlap and latency from the retained timestamps. [Exact client fixture](https://github.com/steliosx/alerta-fastpath/blob/58c7732e8a5bc9de3d2ccb1338989199ffe4af8e/bench/queue_cadence/independent.py)

```sh
python3 bench/audit_independent_badges.py \
  bench/results/2026-12-03-independent-badges-forward.json.gz \
  bench/results/2026-12-03-independent-badges-reverse.json.gz
```
