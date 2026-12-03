# Fastpath for Alerta

Fastpath is a Python fork of Alerta 9.1.0 for service desks using PostgreSQL and site-owned Python hooks. Its first-party integrations are Zabbix 7.0 LTS (7.0.25+), a generic inbound mapper for Veeam ONE and other sources, and a customer-routed outbound webhook. It supports a single PostgreSQL writer and offers native connection pooling. The deployment targets are one site or two data sites with an etcd witness in a third site. The Rust implementation and its benchmark archive live in Alrust.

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

[Try the tested desk pilot](docs/desk-pilot.md) · [Choosing performance changes for an operator shift](docs/shift-performance.md) · [Supported integrations, payload examples and qualification](docs/integrations.md) · [Service desk experiments and measurements](bench/results/2026-12-02-operator-shift.md)

## What to evaluate

- **Search correctness.** PostgreSQL AND and OR chains preserve each operand, including the third term. Customer filtering and bind parameters remain part of the query.
- **Security.** The Fastpath factory checks the effective configuration before opening the database. SQL debug logging omits bound data. The PostgreSQL smoke test exercises tenant isolation, immediate API key revocation and persisted duplicate counts.
- **Performance.** Compare direct connections, native pooling and PgBouncer on the same authenticated workload. The [request-flow inventory](docs/request-flows.md) identifies the queries and plugin hooks that determine the cost of each route. [Benchmark instructions](bench/README.md)
- **Availability.** For one site, an application worker can pool directly to PostgreSQL. For three sites, keep one writer, a standby at the second data site, and a third-site etcd voter. [Topology and promotion tests](docs/dual-site.md)

On the 100,000-alert hosted test, full-ID reads rose from 31 to 406 requests/s and duplicate ingest from 188 to 279 requests/s versus the earlier Python Fastpath with direct connections. The candidate used native pooling, eight clients and a single database writer. [Per-flow throughput, p99 latency, index costs and raw evidence](bench/results/2026-12-02-pooling.md)

The goal is 10× stock throughput on a specified workload at comparable or better tail latency, with matching stored results. Earlier Alrust measurements motivate the experiment. They do not measure this fork. [Baseline, compatibility and acceptance criteria](docs/evaluation.md)

This is a development build. Before deployment, qualify your plugin set, review the runtime dependency pins, and exercise both promotion directions with a representative dataset. Upstream and local changes are recorded in [provenance](docs/provenance.md).
