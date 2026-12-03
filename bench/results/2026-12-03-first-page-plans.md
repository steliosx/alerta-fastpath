# One database snapshot for an operator’s first page

A concurrent status change can leave the ordinary Alerta first page reporting zero total alongside one open alert, or an empty page alongside a distribution counting one. Fastpath can now compute rows and exact counts on one snapshot, while retaining the full public response. The draft selects an independent scalar check for empty counts. The option is off by default. [Application source](https://github.com/steliosx/alerta-fastpath/commit/8a3dc6ee93218a8cb7a207516fdb227d637d58c6) · [Configuration](../../docs/operator-queue.md#exact-counts-and-full-rows-from-one-snapshot)

## Which desk benefited

These are median milliseconds for the real authenticated full page of ten alerts on PostgreSQL 16.16. Each cell compares the ordinary two statements with the chosen single statement on the same runner. Each arm has eight warm observations split across opposite trial orders. The 100,000-alert database assigned 60% of alerts to the large customer and 1% to the quiet customer.

| Indexes and application placement | Large customer | Quiet customer | Empty customer |
| --- | ---: | ---: | ---: |
| No extra indexes, local | 60.36 → 61.82 | 46.93 → 47.66 | 43.92 → 24.23 |
| Tenant count and global receipt order indexes, local | 13.92 → 13.07 | 2.77 → 3.05 | 2.11 → 2.21 |
| Same indexes, 50 ms application-to-database round trip | 322.29 → 271.76 | 311.97 → 260.53 | 311.87 → 259.86 |

Locality mattered more than this option. The scalar plan kept a parallel sorted scan available on the unindexed broad page, and used an index-only count and a bounded index scan on the indexed desk. Every trial checked ordered IDs, customer, full-response hashes and both distributions before recording latency. A new request observed each committed status change. The local plan traces were collected separately from timed requests. Real site fixtures also exercised a replaced list loader, a record converter and the registered database class's original hook. [Full scalar results and execution plans](2026-12-03-page-plans-scalar.json.gz) · [Hosted trial](https://github.com/steliosx/alerta-fastpath/actions/runs/47078336363)

## Why two other query shapes stayed experimental

A correlated lateral query scanned the unindexed broad alerts twice with a serial sort; the ordinary ten-alert page took 71.6 ms and the combined one took 95.9 ms on its runner. A different design computed matching IDs once, counted from that relation, then fetched only the selected records. It helped an unindexed quiet tenant (55.5 → 31.2 ms), but a broad indexed desk went from 15.1 to 68.7 ms. Its materialized set prevented the inexpensive independent count-index and receipt-order scans. With paired count aggregation the same indexed comparison went from 16.6 to 77.5 ms. Each ratio uses the two-read control on the same runner; the different runners' absolute times are unsuitable for ranking close results. [Lateral plans](2026-12-03-page-plans-lateral.json.gz) · [Single membership scan](2026-12-03-page-plans-narrow.json.gz) · [Paired aggregation](2026-12-03-page-plans-narrowpaired.json.gz) · [Hosted membership trial](https://github.com/steliosx/alerta-fastpath/actions/runs/47079131584)

Sites running with a tight statement timeout should include it in the pilot. The earlier correlated prototype failed 24 of 24 held-out requests at an 86 ms timeout while ordinary requests completed all 24. Separate installed-site checks showed why custom enum label arrays need an explicit text cast. The source retained here includes that correction, checks for site-defined loaders and preserves positional and empty binding styles by using the ordinary query in those cases. [Independent timeout and schema review](https://github.com/steliosx/alerta-fastpath/blob/59c01e0e53092b41e5cd74c57a2eac86ed636102/bench/results/2026-12-03-public-first-page-tail-risk.md)

Run `python3 bench/audit_first_page_plans.py` to verify the four retained full trials and reproduce their medians. For a fresh disposable database use the pinned [scalar/lateral harness](https://github.com/steliosx/alerta-fastpath/blob/33454aad9424bc8bfda385ab27dfa7417a766e5a/bench/count_page_snapshot.py) or [single-scan harness](https://github.com/steliosx/alerta-fastpath/blob/992ca21e5e14cd801e37f3daed206fcea4793001/bench/count_page_snapshot.py). Compare the exact rows, counts, change visibility, statement budget and end-user latency on the site's own tenant sizes and installed Python customizations.
