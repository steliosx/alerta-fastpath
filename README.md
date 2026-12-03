# Fastpath for Alerta

Fastpath is a Python fork of Alerta 9.1.0 for teams that depend on their existing Python plugins and want to run on PostgreSQL across two sites. It keeps the Alerta API and plugin entry points as the starting point. The Rust implementation and its benchmark archive live in Alrust.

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
- **Performance.** The first experiment measures duplicate ingest against stock and tuned Alerta. The optional ID-prefix index can be applied to a lab clone. Each timed run must pass a persistence check. [Benchmark instructions](bench/README.md)
- **Dual-site operation.** Two application VMs per data site, a single PostgreSQL writer, an asynchronous standby and a third-site etcd witness are the target. [Topology and promotion tests](docs/dual-site.md)

The first local [verification report](bench/results/README.md) records the installed-wheel tests and a live three-arm functional trial.

The goal is 10× stock throughput on a specified workload at comparable or better tail latency, with matching stored results. Earlier Alrust measurements motivate the experiment. They do not measure this fork. [Baseline, compatibility and acceptance criteria](docs/evaluation.md)

This is a development build. Before deployment, qualify your plugin set, review the runtime dependency pins, and exercise both promotion directions with a representative dataset. Upstream and local changes are recorded in [provenance](docs/provenance.md).

For large PostgreSQL installations, compare [authenticated recent-history performance](bench/results/2026-12-03-indexed-product.md) and the [optional index installation, standby checks and rollback](docs/indexed-history-deployment.md).
