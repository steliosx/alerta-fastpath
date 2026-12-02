# Fastpath for Alerta

Fastpath is a Python fork of Alerta 9.1.0 for teams that depend on their existing Python plugins. It supports a single PostgreSQL writer and offers native connection pooling. The deployment targets are one site or two data sites with an etcd witness in a third site. The Rust implementation and its benchmark archive live in Alrust.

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
- **Performance.** Compare direct connections, native pooling and PgBouncer on the same authenticated workload. The [request-flow inventory](docs/request-flows.md) identifies the queries and plugin hooks that determine the cost of each route. [Benchmark instructions](bench/README.md)
- **Availability.** For one site, an application worker can pool directly to PostgreSQL. For three sites, keep one writer, a standby at the second data site, and a third-site etcd voter. [Topology and promotion tests](docs/dual-site.md)

The first local [verification report](bench/results/README.md) records the installed-wheel tests and a live three-arm functional trial.

The goal is 10× stock throughput on a specified workload at comparable or better tail latency, with matching stored results. Earlier Alrust measurements motivate the experiment. They do not measure this fork. [Baseline, compatibility and acceptance criteria](docs/evaluation.md)

This is a development build. Before deployment, qualify your plugin set, review the runtime dependency pins, and exercise both promotion directions with a representative dataset. Upstream and local changes are recorded in [provenance](docs/provenance.md).
