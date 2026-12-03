# End-to-end operator ACK at 100,000 alerts

This experiment measures an authenticated `PUT /alert/<id>/action` through Fastpath's real application factory, PostgreSQL backend and native connection pool. Each successful request must return HTTP 200, preserve the selected alert's identity and tenant, set the status to `ack`, and insert exactly one history entry with the expected actor, note and action timeout. The alert's original timeout is a separate field. Every prior history entry must survive. A digest verifies all untouched rows, including all east-tenant alerts.

The product control is `1e602402f877838d8a8f3d8476a30a3da9ea5532` from PR #15. The two stock-index arms use the same exported application. One disables `FASTPATH_SKIP_UNCHANGED_ACTION_METADATA` and one enables it. The optional third arm copies that application into a temporary directory, substitutes the catalog-guarded sparse continuation query from PR #19 and creates its partial index in a private database clone. The benchmark verifies the emitted SQL against the qualified query. The sparse predicate requires a qualifying plain text ID column with a deterministic collation. The original prefix check is the fallback when its catalog proof fails.

The template uses libc C.UTF-8 and only the indexes in the shipped alerts schema. It has two tenants, varied event histories and ten independent legacy-length IDs. Matched requests use distinct, spread-out west-tenant rows. One group starts with one tag and eligible metadata. The other has two tags and exercises the fallback. All three arms receive the same targets, in rotating order. The flags preserve the existing gate for custom hooks, models and metadata that require normalization. The experiment uses the supplied handlers.

The runner records full HTTP transfer time, cluster WAL per request and real statement counts, rows, WAL, shared-buffer hits and reads from `pg_stat_statements`. Actual read and update plans for one warm point lookup are collected after the HTTP measurements in rolled-back transactions. The evidence identifies these independent probes separately. The workload uses one foreground client, four Gunicorn threads and four native pool slots per API. Use this as a single-operator comparison; a mixed staff shift needs its own request mix and concurrency.

## Reproduce

Use the locked Fastpath Python environment, PostgreSQL with `pg_stat_statements`, libc C.UTF-8 and the existing bench bootstrap's PgBouncer executable on PATH.

```sh
python -m unittest bench.test_ack_http_100k fastpath_tests.test_action_metadata
python bench/ack_http_100k.py --disposable-local --rows 1000 --pairs 3 --include-sparse > pilot.json
python bench/ack_http_100k.py --disposable-local --rows 100000 --pairs 24 --include-sparse > large.json
```

The manual `Fastpath checks` workflow selects this qualification with `ack_http_scale=true` on the benchmark branch. It gates the larger run on the pilot and emits compressed evidence as `FASTPATH_ACK_1K_GZIP` and `FASTPATH_ACK_100K_GZIP` log records. Set `FASTPATH_PG_BINDIR` or `FASTPATH_PG_SHAREDIR` to use a private PostgreSQL installation locally.

The hosted 1k and 100k checks completed on PostgreSQL 18.7. [Results, qualifications and raw samples](results/2026-12-03-operator-ack-http-scale.md)
