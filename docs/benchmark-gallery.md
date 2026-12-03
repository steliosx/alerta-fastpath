# Fastpath benchmark gallery

How quickly can the desk open a live alert, and how much traffic reaches PostgreSQL when senders repeat alerts? These ten whiteboards compare Fastpath with Alerta 9.1.0 on synthetic workloads. Each pair comes from separate measured runs. The shared start lets you compare the results visually.

In the latency charts, a common clock runs in slow motion. Each bar stops at the measured time, so shorter is faster. The completion chart accumulates real five-minute counts. The sender chart compares verified duplicates per second across fixed-duration trials, where longer is better. The GIFs loop, and readers who prefer reduced motion see the final chart.

| Workload | Charts |
| --- | --- |
| Busy service desk | [Open an alert](#open-one-alert-by-id) · [Refresh counts](#refresh-the-list-with-exact-counts) · [Duplicate receipt](#receive-a-full-duplicate-receipt) · [Scheduled work](#finish-scheduled-desk-work) |
| History | [Newest events](#open-the-newest-history) · [Remote history](#read-history-across-sites) |
| Lookup and ingestion | [Sender receipt](#follow-a-sender-receipt) · [Short link](#open-a-short-alert-link) · [Missing ID](#resolve-a-missing-alert-id) · [Eight senders](#ingest-duplicate-alerts) |

The first four charts use two service-desk trials. Each build ran for 35 minutes against 200,000 alerts at 96 scheduled operations per second. The second runner reversed the build order. Tuned Alerta used PgBouncer and Fastpath used native pooling, both with eight database connections. The p95 measures the time by which 95% of completed operations finished. Later charts specify their own workloads and settings.

## Open one alert by ID

How long does an operator wait to open a single alert on a busy desk?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/open-alert.png">
  <img src="./images/benchmark-gallery/open-alert.gif" alt="Alerta ran first: Tuned Alerta 255.9 ms, Fastpath 9.0 ms. Fastpath ran first: Tuned Alerta 245.9 ms, Fastpath 12.7 ms." width="800">
</picture>

| p95 of completed lookups (ms) | Tuned Alerta | Fastpath |
| --- | ---: | ---: |
| Alerta ran first | 255.9 | 9.0 |
| Fastpath ran first | 245.9 | 12.7 |

Both runners put Fastpath’s p95 below 13 ms for a known alert in one tenant. Timing starts at the scheduled offer. The completion chart accounts for offers that the desk was too busy to take.

[Play GIF](./images/benchmark-gallery/open-alert.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md) · [Alerta-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/stock-first/summary.json) · [Fastpath-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/fastpath-first/summary.json)

## Refresh the list with exact counts

How long does a desk refresh take when it must include exact severity and status counts?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/refresh-list.png">
  <img src="./images/benchmark-gallery/refresh-list.gif" alt="Alerta ran first: Tuned Alerta 220.4 ms, Fastpath 39.9 ms. Fastpath ran first: Tuned Alerta 210.4 ms, Fastpath 49.0 ms." width="800">
</picture>

| p95 of completed list reads (ms) | Tuned Alerta | Fastpath |
| --- | ---: | ---: |
| Alerta ran first | 220.4 | 39.9 |
| Fastpath ran first | 210.4 | 49.0 |

Both builds returned the full list and exact severity and status counts. Alerta issued two count queries per list and Fastpath combined them into one. The measured difference includes connection management as well as the query change.

[Play GIF](./images/benchmark-gallery/refresh-list.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md) · [Alerta-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/stock-first/summary.json) · [Fastpath-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/fastpath-first/summary.json)

## Receive a full duplicate receipt

How long does a sender wait for the complete API response after repeating an alert?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/duplicate-receipt.png">
  <img src="./images/benchmark-gallery/duplicate-receipt.gif" alt="Alerta ran first: Tuned Alerta 169.7 ms, Fastpath 4.0 ms. Fastpath ran first: Tuned Alerta 146.3 ms, Fastpath 10.0 ms." width="800">
</picture>

| p95 of completed submissions (ms) | Tuned Alerta | Fastpath |
| --- | ---: | ---: |
| Alerta ran first | 169.7 | 4.0 |
| Fastpath ran first | 146.3 | 10.0 |

Four direct API senders repeated alerts under the same mixed desk load. The timer included the complete HTTP response. The eight-sender trial below measures delivery rate under a different load.

[Play GIF](./images/benchmark-gallery/duplicate-receipt.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md) · [Alerta-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/stock-first/summary.json) · [Fastpath-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/fastpath-first/summary.json)

## Finish scheduled desk work

How much scheduled work actually finishes when new requests keep arriving?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/desk-completion.png">
  <img src="./images/benchmark-gallery/desk-completion.gif" alt="Completed out of 201,600 scheduled operations per run. Fastpath completed all offers on the first runner and 201,464 on the second." width="800">
</picture>

| Run order | Tuned Alerta | Fastpath |
| --- | ---: | ---: |
| Alerta ran first | 150,218 / 201,600 (74.51%) | 201,600 / 201,600 (100.00%) |
| Fastpath ran first | 157,414 / 201,600 (78.08%) | 201,464 / 201,600 (99.93%) |

Across both runs, tuned Alerta completed 307,632 of 403,200 scheduled operations (76.30%) and Fastpath completed 403,064 (99.97%). Fastpath missed 136 on the second runner. The fixed offer rate leaves the saturation point open.

[Play GIF](./images/benchmark-gallery/desk-completion.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md) · [Alerta-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/stock-first/summary.json) · [Fastpath-first data](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/fastpath-first/summary.json)

## Open the newest history

How long does an administrator wait for the ten newest history events across all customers?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/recent-history.png">
  <img src="./images/benchmark-gallery/recent-history.gif" alt="10 newest events: Alerta 9.1.0 564.95 ms, Fastpath 7.43 ms." width="800">
</picture>

| Median HTTP response (ms) | Alerta 9.1.0 | Fastpath |
| --- | ---: | ---: |
| 10 newest events | 564.95 | 7.43 |

The administrator received the ten newest events across customers in both builds. In this warm PostgreSQL 16.16 trial, Fastpath combined optional history indexes with query projection and formatting changes. The indexes add storage and write cost.

[Play GIF](./images/benchmark-gallery/recent-history.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/9eb429882b08aebf2bc9e137398b73fdb0c0edc8/bench/results/2026-12-03-stock-indexed-history.md) · [Raw measurements](https://github.com/steliosx/alerta-fastpath/blob/9eb429882b08aebf2bc9e137398b73fdb0c0edc8/bench/results/2026-12-03-stock-indexed-history-100000.json)

## Read history across sites

How long does a remote operator wait for a customer’s 1,000-entry history page?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/wan-history.png">
  <img src="./images/benchmark-gallery/wan-history.gif" alt="1,000 history entries: Alerta 9.1.0 592.9 ms, Fastpath 229.8 ms." width="800">
</picture>

| Median HTTP response (ms) | Alerta 9.1.0 | Fastpath |
| --- | ---: | ---: |
| 1,000 history entries | 592.9 | 229.8 |

Each build delivered the same 14,207-byte gzip entity over a reused connection. Fastpath delivered the full page 363.1 ms sooner at the median. The 100,000-alert lab used a 50.2 ms emulated round trip, 9.57 Mbit/s downstream and 30 warm requests per condition. Production TLS and shared-link contention need a separate test.

[Play GIF](./images/benchmark-gallery/wan-history.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/1000c5629a147c14a2ae02180eb91ecdc1094e3e/docs/history-wan.md#hosted-measurements) · [Raw measurements](https://github.com/steliosx/alerta-fastpath/blob/1000c5629a147c14a2ae02180eb91ecdc1094e3e/bench/results/2026-12-03-wan-history-100000.json)

## Follow a sender receipt

A sender gives the desk its latest receipt ID. How quickly can the operator open the full alert?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/receipt-id.png">
  <img src="./images/benchmark-gallery/receipt-id.gif" alt="Latest receipt ID: Alerta 9.1.0 8.38 ms, Fastpath 2.83 ms." width="800">
</picture>

| Median HTTP response (ms) | Alerta 9.1.0 | Fastpath |
| --- | ---: | ---: |
| Latest receipt ID | 8.38 | 2.83 |

After a duplicate arrives, the sender can give the desk its latest receipt instead of the alert’s original ID. This lookup returned the full matching alert. The two builds shared the same trigram indexes on PostgreSQL 16.16. In the 100,015-alert fixture, 512 latest receipts differed from their original IDs. Each median uses ten warm responses across two database clones.

[Play GIF](./images/benchmark-gallery/receipt-id.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) · [Raw measurements](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-receipt-detail-100k.json.gz)

## Open a short alert link

How quickly can an operator open an alert from a site’s existing short ID prefix?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/site-prefix.png">
  <img src="./images/benchmark-gallery/site-prefix.gif" alt="Site-defined ID prefix: Alerta 9.1.0 7.53 ms, Fastpath 2.03 ms." width="800">
</picture>

| Median HTTP response (ms) | Alerta 9.1.0 | Fastpath |
| --- | ---: | ---: |
| Site-defined ID prefix | 7.53 | 2.03 |

Both builds resolved the same site-defined short prefix to the complete alert in the indexed 100,015-alert fixture. The median covers ten warm responses. Prefix selectivity and collisions can change the lookup cost.

[Play GIF](./images/benchmark-gallery/site-prefix.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) · [Raw measurements](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-receipt-detail-100k.json.gz)

## Resolve a missing alert ID

How long does the desk wait to learn that a full alert ID or superseded receipt no longer resolves?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/missing-id.png">
  <img src="./images/benchmark-gallery/missing-id.gif" alt="Missing full ID: Alerta 9.1.0 7.46 ms, Fastpath 2.50 ms." width="800">
</picture>

| Median HTTP response (ms) | Alerta 9.1.0 | Fastpath |
| --- | ---: | ---: |
| Missing full ID | 7.46 | 2.50 |

Both builds returned a scoped miss when the full identifier had no match. The numbers cover ten warm responses per build on the same indexed 100,015-alert fixture. The trial checked unauthorized links in a separate case.

[Play GIF](./images/benchmark-gallery/missing-id.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) · [Raw measurements](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-receipt-detail-100k.json.gz)

## Ingest duplicate alerts

How many repeat alerts can eight independent senders confirm in PostgreSQL each second?

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./images/benchmark-gallery/sender-capacity.png">
  <img src="./images/benchmark-gallery/sender-capacity.gif" alt="Distinct-key duplicate ingestion rates in three paired runs. Fastpath reached 232 to 296 verified writes per second; Alerta reached 129 to 155." width="800">
</picture>

| Repetition | Alerta 9.1.0 (verified duplicates/s) | Fastpath (verified duplicates/s) |
| --- | ---: | ---: |
| Run 1 | 155.272 | 231.986 |
| Run 2 | 129.201 | 295.513 |
| Run 3 | 139.496 | 295.755 |

Eight senders each held one request in flight, used a distinct API key and targeted their own existing alert. Each bar shows the mean rate for one 24-second trial, calculated from full HTTP receipts reconciled with PostgreSQL. The animation reveals the paired rates together. Stock used direct connections and its original indexes. Fastpath used native pooling and an ID-prefix index. Tail latencies overlapped.

[Play GIF](./images/benchmark-gallery/sender-capacity.gif?raw=1) · [Report](https://github.com/steliosx/alerta-fastpath/blob/f2fd32a55396516fde3039a790fae64af49cd78e/bench/results/2026-12-03-stock-duplicate-capacity.md) · [Phase data](https://github.com/steliosx/alerta-fastpath/blob/f2fd32a55396516fde3039a790fae64af49cd78e/bench/results/2026-12-03-stock-duplicate-capacity.json) · [Raw client timings](https://github.com/steliosx/alerta-fastpath/blob/f2fd32a55396516fde3039a790fae64af49cd78e/bench/results/2026-12-03-stock-duplicate-capacity.json.gz)

## Repeat a comparison

Choose the report closest to your workload and follow its setup. Record your build, PostgreSQL version, indexes, connection pool, plugins and offered load alongside the results. For a busy desk, report missed offers with latency. For senders, reconcile the accepted receipts with the stored duplicate counts.

The values, units, run order and evidence links are available as [desk data](images/desk_cards.json) and [backend data](images/backend_cards.json). With Pillow and Noto Sans or DejaVu Sans installed, run `python3 docs/images/render_gallery.py` from the repository root to redraw the whiteboards from those files.
