# Fastpath for Alerta

Fastpath is an independently maintained Python fork of Alerta 9.1.0 for teams that rely on Python plugins and run PostgreSQL. It builds on Alerta’s API and plugin entry points and targets both single-site and two-data-site deployments. Fastpath has no affiliation with or endorsement from the upstream Alerta project or its maintainers. [Upstream source and attribution](docs/provenance.md)

## How fast can an operator confirm an alert?

**A Fastpath pilot confirmed acknowledgments 16–31× faster at p95 than tuned Alerta 9.1.0** in two synthetic service-desk trials. We timed the complete action, from the scheduled request until the operator could read back the saved ACK. Each runner exercised both builds for 35 minutes each against 200,000 alerts at 96 scheduled operations per second. The second runner reversed the order.

| Desk measure | Tuned Alerta + PgBouncer | Fastpath + native pooling |
| --- | ---: | ---: |
| Confirmed ACK p95, stock-first / Fastpath-first | 418.5 / 407.1 ms | **13.5 / 24.8 ms** |
| Full alert list p95, same runner order | 220.4 / 210.4 ms | **39.9 / 49.0 ms** |
| Scheduled operations completed, both runs | 307,632 / 403,200 (76.30%) | **403,064 / 403,200 (99.97%)** |

Both builds used the same indexes, five built-in plugins and an eight-connection PostgreSQL budget. Fastpath fetched severity and status counts together. Latencies cover completed operations. The completion row includes missed slots. PostgreSQL confirmed one history entry per admitted ACK. [Workload, raw timings and reproduction steps](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

### Receipt lookup and shift reliability

- **Open an alert from a sender’s receipt.** On PostgreSQL 18.7, enabling full-UUID receipt lookup cut the median warm HTTP response from **92.10 to 5.25 ms** with the same Fastpath build and indexes. The database held 100,015 alerts, 95% with a latest receipt different from the alert’s original ID. The extra indexes increased write traffic, and ambiguous receipt IDs could take longer. [Lookup timings and index costs](https://github.com/steliosx/alerta-fastpath/blob/57f8ef8b1da6a9a11a818c750356c7e4d2f17a77/bench/results/2026-12-03-full-receipt-detail.md#postgresql-18-and-a-mature-receipt-population)
- **Follow a full shift.** An earlier pilot completed **4,032 of 4,032 authenticated requests** in an eight-hour, low-volume run on a laptop with one PostgreSQL writer. The final database check accounted for all 96 operator ACKs and 480 distinct sender receipts. [Shift journal and reproduction steps](https://github.com/steliosx/alerta-fastpath/blob/caedaa78d7f7ba8ac784821b557b237a6ca59a2f/bench/results/2026-12-03-eight-hour-shift.md)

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
