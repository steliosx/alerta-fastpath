# Service-desk performance and integration results

The first change I would trial at a desk is to route interactive HTTP to workers near the PostgreSQL writer and load ten actionable rows before requesting exact totals. The most repeatable improvement during a sender burst came from reserving worker capacity for operators. The three supported integrations are Zabbix 7.0 LTS starting at 7.0.25, a configurable inbound mapper and a per-customer outbound webhook. [Deployment topology](../../docs/dual-site.md) · [Integration contracts and examples](../../docs/integrations.md)

## Two desks during a sender burst

Two Gunicorn processes each had four threads and four native database slots. In the shared arm both traffic classes could use the ordinary worker allocation. In the reserved arm the sender used one process and operators used the other. Each independent database clone had the same seed. Each hosted arm/repetition admitted 45 new alerts, five acknowledgements and 160 duplicate receipts, reconciled against PostgreSQL. The baseline was the pooled Python Fastpath at `f61981b`. Timings below are ranges of the three repetition medians, rounded to milliseconds.

| Hosted, 100,000 existing alerts | Search to correct result | Click to confirmed acknowledgement | ACK response to peer visibility | Background duplicate |
| --- | ---: | ---: | ---: | ---: |
| Earlier full alert list | 16–20 ms | 26–28 ms | 19–23 ms | 18 ms |
| Slim queue, shared capacity | 12–13 ms | 28–31 ms | 13–15 ms | 15–16 ms |
| Slim queue, reserved capacity | 6–7 ms | 10–11 ms | 6–7 ms | 24 ms |

The budget stayed at eight slots across arms. Reserving four shortened an operator action at the expense of sender latency. Arrival-to-visible medians varied with the timing of refresh. Five operator actions per repetition are insufficient to estimate a production p99. These trials use healthy synthetic services; none establishes a general 10× speedup. [Hosted raw results](2026-12-02-shift-hosted.json) · [Laptop raw results](2026-12-02-shift-laptop.json) · [Hosted job, including the wheel and promotion checks](https://github.com/steliosx/alerta-fastpath/actions/runs/46978061562)

## Essential integrations

The earlier factory registered 12 upstream receiver adapters; the Fastpath factory registers two inbound adapters and enables the outbound hook only for configured customers. Five alternating cold-process samples with database initialization stubbed showed overlapping startup times. Removing unused adapters narrows the support and qualification surface. It does not establish a per-alert speed gain. The ordinary Alerta route never called twelve vendor parsers on every alert. [Startup measurements](2026-12-02-receiver-startup.json)

A protected real-HTTP workload submitted 32 mapped records and a concurrent high-severity Zabbix packet per round. Hosted median time to finish all 33 was 146 ms with one mapped record per request, 82 ms with groups of eight and 76 ms with one group of 32. Every run reconciled the stored tenant and alert count. Callback delivery used a private certificate-verified HTTPS sink. On both the laptop and the hosted runner, 299 completed notifications used four connections; none reached the wrong tenant. These are synthetic transport and persistence tests. Qualify a real provider with captured problem/recovery and alarm samples. [Hosted receiver results](2026-12-02-essential-receivers-hosted.json) · [Matched laptop results](2026-12-02-essential-receivers-laptop.json)

The malformed array test wrote zero records. A separate recovery test stops a syntactically valid batch on its second record during a customer blackout. The first record remains stored; the third is never processed. Replaying the entire array after the blackout increments the first record's duplicate count. The completed-prefix response header helps the sender identify where to reconcile. [Partial-batch test results](2026-12-02-essential-receivers-partial-laptop.json)

The final application at `9c61db5` repeated the replay after binding outbound notifications to the stored row, removing payloads from receiver audit records and installing the body limit ahead of authentication. The private sink received 303 distinct notifications over four HTTPS connections, with zero foreign deliveries. [Final integration replay](2026-12-02-essential-receivers-final-laptop.json)

## Results across the shift

| Experiments | What to take into a pilot |
| --- | --- |
| 1, 3, 5–8, 10 · queue, paging and search | Load the compact first page and fetch totals on demand. Compare an active-alert index and scalar resource/event trigrams with your write rate. One- and two-character terms and service arrays behave differently. [Queue, search and WAL measurements](../../docs/operator-queue.md) |
| 2, 4, 9, 20, 26 · browser refresh, deltas, search and actions | Pause hidden tabs, cancel stale search results and reconcile a lost acknowledgement response before any retry. The two-browser harness checks what both desks display and verifies storage separately. [Operator console and measurements](../../docs/operator-console.md) |
| 11, 12 · history and handover | At 10,000 alerts the per-alert summary brought flapping and standing medians from roughly 100 ms to 15 ms, with write WAL rising from 776 to 924 bytes. A full history projection used 15,536 bytes per write. [History and handover evidence](../../docs/desk-history-probe.md) |
| 13–16 · intake and blackouts | With 12,002 blackout rules, ordinary duplicate intake used seven SQL calls instead of nine. Recovery used ten instead of thirteen. The old and new arms produced identical final state across two reversed repetitions. Broad suppression returned one database row instead of 400. [Intake evidence](../../docs/intake-policy-trial.md) · [Concurrency tests](../../fastpath_tests/test_ingest_storm.py) |
| 17 · plugin latency and outbound delivery | Reuse tenant-scoped HTTPS sessions. An experimental outbox reduced ingest latency but delayed delivery and needed receiver idempotency after a crash. The Fastpath factory uses inline notification delivery. [Outbox fault-injection results](../../docs/notification-outbox-trial.md) |
| 18, 23 · desk capacity and sender batching | The desk gained time from reserved capacity. Use bounded batches and selective retry in a sender. Measure both operator latency and the oldest pending send. [Hosted desk](2026-12-02-shift-hosted.json) · [Hosted sender replay](2026-12-02-essential-receivers-hosted.json) |
| 19, 21 · bulk actions and credentials | A bounded ID-only selection improved 1,000-item dispatch in both isolated repetitions. Synchronous status updates did not show a repeatable improvement. Separate sender credentials reduced contention and preserve individual revocation. [Bulk and key results](../../docs/operator-queue.md) |
| 22, 25, 27 · observability and connections | A 49-request probe cut durable timer updates from 49 to six plus a local flush. A worker crash can lose unflushed telemetry. A per-scrape query snapshot reduced 343 application statements to 147. Staggering scrapes reduced foreground p95 in all six layout comparisons, with zero 503s in 1,440 checked requests. [Worker and scrape results](../../docs/worker-metrics.md) |
| 24 · WAN placement | With 50 ms of injected RTT, median full browser acknowledgement was 234 ms across HTTP versus 1,920 ms with SQL across the WAN. Keep chatty database work local to the writer. [Placement method, 10/50/100 ms results and limits](../../docs/dual-site.md) |
| 28–30 · shift ageing and maintenance | Compare small committed cleanup batches, vacuum, checkpoints and verified online backups while real foreground reads and updates continue. The local streaming standby measures WAL lag. Compressed churn and localhost replication need a subsequent long-duration, representative deployment test. [Maintenance results](../../docs/desk-maintenance-probe.md) |

## Reproduce the core comparison

From the repository root, use the locked Python environment and local PostgreSQL server/client binaries with PgBouncer installed. The drivers create private clusters, seeded database clones and temporary credentials. The notification trial also requires OpenSSL. Set `FASTPATH_PG_BINDIR` to the selected server's binary directory. Keep the JSON outputs and note your CPU limits, whether the machine was shared, the source commits, versions and network placement.

```sh
.venv/bin/python bench/operator_shift.py --disposable-local --rows 100000 --cycles 5 --repetitions 3
.venv/bin/python bench/essential_receivers.py --disposable-local --repetitions 3
.venv/bin/python bench/receiver_startup.py --repetitions 5
```

Use `operator_suite=true` on the manual Fastpath checks workflow for a comparable hosted run. Pilot each candidate separately with matched data and the same credentials, compare per-workload tails, check both databases and both desks, and record regressions before changing defaults.
