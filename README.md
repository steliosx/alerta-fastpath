# Fastpath for Alerta

Fastpath is an independently maintained Python fork of Alerta 9.1.0 for teams that rely on Python plugins and run PostgreSQL. It builds on Alerta’s API and plugin entry points and targets both single-site and two-data-site deployments. Fastpath has no affiliation with or endorsement from the upstream Alerta project or its maintainers. [Upstream source and attribution](docs/provenance.md)

## How fast can an operator confirm an alert?

**A Fastpath pilot confirmed acknowledgments 16–31× faster at p95 than tuned Alerta 9.1.0** in two synthetic service-desk trials. We timed the complete action, from the scheduled request until the operator could read back the saved ACK. Each runner exercised both builds for 35 minutes each against 200,000 alerts at 96 scheduled operations per second. The second runner reversed the order.

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./docs/images/confirmed-ack-whiteboard.png">
  <img src="./docs/images/confirmed-ack-whiteboard.gif" alt="Side-by-side p95 times to confirm an ACK. In run A, tuned Alerta took 418.5 ms and Fastpath took 13.5 ms. In run B, they took 407.1 and 24.8 ms respectively." width="800">
</picture>

All four bars start together and stop at their measured p95. Playback runs 20× slower than real time so you can see when each finishes. [Watch the side-by-side comparison](docs/images/confirmed-ack-whiteboard.gif?raw=1) · [Still image](docs/images/confirmed-ack-whiteboard.png) · [Benchmark report](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

[Explore ten more animated benchmarks covering desk response times, history over a WAN, receipt lookups and PostgreSQL ingestion.](docs/benchmark-gallery.md)

### Four actions on the same busy desk

Each cell shows the stock-first runner followed by the Fastpath-first runner. The p95 is the time by which 95% of completed operations had returned a result.

| Desk measure | Tuned Alerta + PgBouncer | Fastpath + native pooling |
| --- | ---: | ---: |
| Acknowledge an alert and read it back, p95 | 418.5 / 407.1 ms | **13.5 / 24.8 ms** |
| Open one alert by ID, p95 | 255.9 / 245.9 ms | **9.0 / 12.7 ms** |
| Refresh the full alert list with exact counts, p95 | 220.4 / 210.4 ms | **39.9 / 49.0 ms** |
| Submit a duplicate alert and receive its full API response, p95 | 169.7 / 146.3 ms | **4.0 / 10.0 ms** |
| Scheduled operations completed, both runs | 307,632 / 403,200 (76.30%) | **403,064 / 403,200 (99.97%)** |

Both builds used the same indexes, five built-in plugins and an eight-connection PostgreSQL budget. Fastpath fetched severity and status counts together. The completion row includes missed slots. PostgreSQL confirmed one history entry per admitted ACK. [Workload, raw timings and reproduction steps](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

<details>
<summary>Watch the four actions on one time scale (stock-first runner)</summary>

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="./docs/images/operator-flows.png">
  <img src="./docs/images/operator-flows.gif" alt="Stock-first runner. Confirmed ACK, single alert, full list and duplicate receipt all finish sooner on Fastpath. Exact p95 times for both runners are in the table above." width="760">
</picture>

[Open four-action animation](docs/images/operator-flows.gif) · [Static chart](docs/images/operator-flows.png) · [First runner’s raw measurements](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/sustained-2026-12-03/stock-first/summary.json)

</details>

### Six more head-to-head measurements

These studies used different Fastpath builds and workloads. Each link gives the exact revisions, settings and raw results. The history and lookup rows measure time to receive the whole HTTP response. The sender row measures how many duplicates reached PostgreSQL each second.

| Operator or sender task | Alerta 9.1.0 | Fastpath pilot | Test conditions |
| --- | ---: | ---: | --- |
| See the 10 newest history entries across all customers, median | 564.95 ms | **7.43 ms** | 100,000 alerts, admin view, optional Fastpath history indexes. [History trial](https://github.com/steliosx/alerta-fastpath/blob/9eb429882b08aebf2bc9e137398b73fdb0c0edc8/bench/results/2026-12-03-stock-indexed-history.md) |
| Read 1,000 customer history entries over a WAN, median | 592.9 ms | **229.8 ms** | 50.2 ms emulated round trip, warm reused connection, gzip on both. [WAN trial](https://github.com/steliosx/alerta-fastpath/blob/1000c5629a147c14a2ae02180eb91ecdc1094e3e/docs/history-wan.md#hosted-measurements) |
| Follow a sender’s latest full receipt ID, median | 8.38 ms | **2.83 ms** | Same two PostgreSQL trigram indexes, 100,015 alerts. [Receipt trial](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) |
| Find an alert from a short site-defined ID prefix, median | 7.53 ms | **2.03 ms** | Same indexed fixture, full alert returned. [Prefix lookup](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) |
| Resolve a stale or missing full ID, median | 7.46 ms | **2.50 ms** | Same indexed fixture, including the lookup miss. [Missing-ID lookup](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#what-reached-the-desk) |
| Ingest duplicates from eight senders with distinct API keys | 129–155/s | **232–296/s** | Three 24-second repetitions. Stock used direct connections and original indexes. Fastpath used native pooling and an ID-prefix index. [Sender trial](https://github.com/steliosx/alerta-fastpath/blob/f2fd32a55396516fde3039a790fae64af49cd78e/bench/results/2026-12-03-stock-duplicate-capacity.md) |

The history indexes add write and replication cost. The lookup fixture had 512 alerts whose latest receipt differed from their original ID. Use the closest match to your traffic when repeating a comparison.

### Tuning within Fastpath

- **Open an alert from a sender’s receipt.** On PostgreSQL 18.7, enabling full-UUID receipt lookup cut the median warm HTTP response from **92.10 to 5.25 ms** with the same Fastpath build and indexes. The database held 100,015 alerts, 95% with a latest receipt different from the alert’s original ID. The extra indexes increased write traffic, and ambiguous receipt IDs could take longer. [Lookup timings and index costs](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#postgresql-18-and-a-mature-receipt-population)
- **Refresh a console while keeping keyboard focus.** Reusing alert rows cut median browser update and layout time from **1.1–1.2 to 0.2–0.3 ms** for one changed alert on a ten-row desk. The focused ACK button kept focus in all 240 updates. [Chromium measurements](https://github.com/steliosx/alerta-fastpath/blob/24ba7660728c62c8784a831c47bd2c83c75c6cf1/bench/results/2026-12-03-keyed-console.md)
- **Absorb a Zabbix alert storm.** With eight synthetic senders repeating the same alert, changing Gunicorn from one eight-thread worker to four two-thread workers raised verified Zabbix duplicates from **264 to 527 per second**. The PostgreSQL row lock still limited this workload. [Receiver contention trial](https://github.com/steliosx/alerta-fastpath/blob/0302a9a56ee3d4ef3b638855c98934f5cb4f1fa4/bench/results/2026-12-03-receiver-contention.md)

**Over a full shift**, an earlier pilot completed **4,032 of 4,032 authenticated requests** in an eight-hour, low-volume run on a laptop with one PostgreSQL writer. The final database check accounted for all 96 operator ACKs and 480 distinct sender receipts. [Shift journal and reproduction steps](https://github.com/steliosx/alerta-fastpath/blob/caedaa78d7f7ba8ac784821b557b237a6ca59a2f/bench/results/2026-12-03-eight-hour-shift.md)

## Get started

Use a dedicated virtual environment on Linux x86-64 with glibc 2.34+, CPython 3.12, a C compiler and PostgreSQL client development headers (`pg_config`). From the repository root:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
bash scripts/install-locked.sh
python -m unittest discover -s fastpath_tests -v
python -m unittest tests.test_queryparser.PostgresQueryTestCase
```

Configure the PostgreSQL URL, authentication and secret as described in the [run guide](docs/run.md). The supported WSGI entry point is `alerta.fastpath:create_app()`. Use a fresh database to evaluate the fork. Upstream startup initializes and updates its schema.

## What to evaluate

- **Search correctness.** PostgreSQL AND and OR chains preserve each operand, including the third term. Customer filtering and bind parameters remain part of the query.
- **Security.** The Fastpath factory checks the effective configuration before opening the database. SQL debug logging omits bound data. The PostgreSQL smoke test exercises tenant isolation, immediate API key revocation and persisted duplicate counts.
- **Performance.** Replay your desk’s mix of list reads, acknowledgments and duplicate alerts on a lab copy. Check missed requests alongside latency, then verify the effects in PostgreSQL. [Benchmark instructions](bench/README.md)
- **Dual-site operation.** Two application VMs per data site, a single PostgreSQL writer, an asynchronous standby and a third-site etcd witness are the target. [Topology and promotion tests](docs/dual-site.md)

The first local [verification report](bench/results/README.md) records the installed-wheel tests and a live three-arm functional trial.

The throughput goal is 10× stock Alerta on a specified workload at comparable or better tail latency, with matching stored results. Finding maximum sustainable throughput requires a separate capacity test. The Rust implementation and its benchmark archive live in Alrust. [Baseline, compatibility and acceptance criteria](docs/evaluation.md)

This is a development build. Before deployment, qualify your plugin set, review the runtime dependency pins, and exercise both promotion directions with a representative dataset. Upstream and local changes are recorded in [provenance](docs/provenance.md).
