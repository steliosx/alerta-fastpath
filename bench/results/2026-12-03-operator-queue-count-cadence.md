# How often should an operator desk fetch exact counts?

**Show compact rows immediately and refresh exact counts separately when the desk can tolerate an older badge.** At 96 offered refreshes/s across eight tabs, broad-tenant rows were available at p95 in about 3 ms with a count every eighth scheduled refresh. That policy completed 336 of 384 broad-tenant refreshes. Requesting exact counts every time completed 192 of 384, whether the client used the full page or a separate count endpoint. [Hosted two-order experiment](https://github.com/steliosx/alerta-fastpath/actions/runs/47098971540)

## Time to see rows and time to finish

Four tabs each saw 600,000 alerts and four saw 10,000. Every request fetched the first ten rows for its authenticated tenant at a specified cutoff. Each tab kept at most one refresh in flight. A refresh that included a separate count exposed its verified rows first, then occupied that tab until its count returned. Each mode had 384 offered refreshes per tenant at each rate, across two visits on each of two runners.

The latency columns show the range of the four visits’ p95s for successful refreshes at 96 aggregate offers/s. Timing starts at the scheduled offer. Row availability is measured after the HTTP payload was read and checked. Browser rendering was outside the measurement.

| Desk request policy | Broad rows available | Broad refresh finished | Broad refreshes completed | Quiet rows available | Quiet refreshes completed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Coherent full alert page with counts | 136–147 ms | 136–147 ms | 192 / 384 | 18–23 ms | 384 / 384 |
| Compact rows, then exact counts every refresh | 4–5 ms | 137–150 ms | 192 / 384 | 11–40 ms | 384 / 384 |
| Compact rows, exact counts every eighth scheduled refresh | 2.7–3.0 ms | 91–93 ms | 336 / 384 | 2.5–3.1 ms | 384 / 384 |
| Compact rows only | 2.7–2.8 ms | 2.7–2.9 ms | 384 / 384 | 2.6–2.8 ms | 384 / 384 |

With an exact count every time, the broad desk could display rows much earlier, but its next scheduled refresh still encountered an outstanding count. With the eighth-refresh policy every one of the 48 scheduled broad counts completed. Its 48 skipped broad refreshes followed those counts. At the lower aggregate rate of 32/s, all four modes completed all 384 offers per tenant. Broad row p95 was 130–132 ms for the full list and 3–4 ms for each compact policy.

Compact row responses were 3,577–3,592 bytes. Full pages were 8,448–8,477 bytes. A separate exact count added just 138–163 response bytes. The latency arose chiefly while waiting for that extra count request to finish. Across both jobs and all modes, the audit matched **6,144 scheduled offers, 5,712 completed desk refreshes and 432 busy-tab skips**. PostgreSQL recorded precisely 1,344 combined full-page statements, 4,368 compact page statements and 1,536 separate exact-count statements in the measured cells.

## Choosing a count policy

- Use the coherent full page when the consumer needs the full alert representation and counts from the same PostgreSQL snapshot.
- Fetch compact rows and counts on every refresh when early rows matter and the desk must refresh the counters each time. Each response observes its own committed state.
- For a fast queue with periodically refreshed badges, the tested eighth-offer policy is a reasonable starting point. Each tab had a nominal count opportunity every two seconds when the eight tabs together offered 32 refreshes/s, or every 667 ms when they offered 96/s. Show when the last count completed and keep its tenant, filters and cutoff with it.
- A desk that only needs the next ten rows can omit the separate count. The compact response still includes continuation information.

Keeping a cutoff fixed does not freeze alert status. In the freshness control, one older alert belonging to the quiet tenant changed from open to acknowledged after the first count. The page still held the same newest ten rows. A fresh count at exactly the same cutoff returned 9,999 open and one acknowledged. Its total stayed at 10,000. Restoring the older alert returned the original counts. This proves a client can display correct current rows alongside an outdated status badge. A continuously changing desk still needs its own freshness target.

## Evidence and replay

Both hosted jobs installed the same wheel from `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` (SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`). PostgreSQL 18.7 held one million physical rows across three tenants. The local database had indexes for counted filters and both global and per-tenant descending receipt-time order. The two Gunicorn workers each had four threads and four native pool slots. Both jobs disabled parallel query workers and used a seven-second statement timeout. The experiment measured local HTTP, stable data after the freshness control and short bursts. Test WAN round trips, active writes and the site's actual desk mix before choosing a production cadence. [Exact fixture](https://github.com/steliosx/alerta-fastpath/blob/bd798cfcea1861f2ec2369692e3fe19c91fd0338/bench/queue_cadence/run.py)

The jobs verified scoped SQL totals, severity and status distributions and every returned compact row for both cutoffs. The offline audit independently reconstructs the ten compact records, including IDs and timestamps, from the generation rules and checks the complete full-page digests against earlier evidence. It checks role and cutoff rotation, the scheduled count on every tab, HTTP byte accounting, both clocks, whether the previous request was outstanding for each skip, and the exact number of SQL calls. The earlier cutoff reduced totals to 599,990 for the broad tenant and 9,999 for the quiet tenant. Both cutoffs appeared in each tenant's eighth-refresh schedule. [Prior full-response reference](2026-12-03-concurrent-full-pages.md)

| Original compressed evidence | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward order](2026-12-03-queue-cadence-forward.json.gz) | 57,501 | `fc00e5bfc3422b2c045dc4b359bf0a3184796e728383d9dd889aeee1f0bc6b1a` |
| [Reverse order](2026-12-03-queue-cadence-reverse.json.gz) | 57,551 | `565efd6514b11d6391835f96edc3c9353ef05e54409e5fa2298d886877f7ec2d` |

```sh
python3 bench/audit_queue_cadence.py \
  bench/results/2026-12-03-queue-cadence-forward.json.gz \
  bench/results/2026-12-03-queue-cadence-reverse.json.gz
```
