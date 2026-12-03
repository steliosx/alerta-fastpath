# Qualify a sparse index for operator ACK metadata

The current optional ACK shortcut reads the exact alert and confirms that the historical prefix writes would touch no other row. Most seeded IDs are canonical 36-character lowercase UUIDs. For their fixed literal prefix, under a deterministic PostgreSQL text collation, every distinct matching ID must be longer than 36 characters and have that UUID as its first 36 characters. A partial index over those first 36 characters stores only continuations. The original LIKE and inequality remain in the exclusion, which searches across customers just as the historical writes do. Customer, tags and attributes on the selected alert are checked independently.

The experiment compares the original guard, the sparse additional predicates, and a catalog-guarded version that takes the original SQL branch when the resolved column cannot be qualified. Each is tested on primary-key-only, full text-pattern index, and partial continuation index clones. Both forced plan modes are verified with prepared statement counters. The report includes actual matched IDs, nested plans, buffers, index sizes, measured WAL, HOT updates and local commit latency. The write groups distinguish canonical and longer IDs and exercise renames in both directions across the 36-character boundary.

Database locale alone is insufficient. On PostgreSQL 18 a nondeterministic collation can ignore punctuation when matching LIKE. The ICU test places a 33-character ID belonging to another customer alongside a canonical UUID. In this collation the shorter ID matches the UUID pattern. The raw sparse predicate can then give the wrong answer. The guarded form checks the catalog's exact relation, column type and collation and must select the stock result. A custom domain also takes the fallback. DDL changing a site's relation definition, custom operators and search path must be considered before any adoption. The lab creates ordinary PostgreSQL tables using the stock query shape. [PostgreSQL 18 LIKE matching](https://www.postgresql.org/docs/18/functions-matching.html) · [PostgreSQL collation catalog](https://www.postgresql.org/docs/18/catalog-pg-collation.html)

The PostgreSQL 18.6 laptop run measured the guarded lookup, both index sizes, and the cost of inserts, updates, renames and deletes. [Results and individual samples](results/2026-12-03-sparse-id.md)

Use the existing Fastpath Python environment, PostgreSQL 18 or later with ICU, PgBouncer on PATH and the compiled libc locales C, C.UTF-8 and en_US.utf8. `FASTPATH_PG_BINDIR` and `FASTPATH_PG_SHAREDIR` can select the private PostgreSQL installation. A missing locale makes that run fail explicitly. An individual locale can be selected with `--collations`. Every harness invocation creates a private Unix-socket-only cluster. The source capture defaults to `eb06153bb70264c6e8f3c3c205d77285c52cf374`.

```sh
python -m unittest fastpath_tests.test_sparse_id_trial fastpath_tests.test_ack_metadata_scale
python bench/sparse_id_trial.py --disposable-local --rows 1000 > sparse-1k.json
python bench/sparse_id_trial.py --disposable-local --rows 100000 > sparse-100k.json
python bench/sparse_id_trial.py --disposable-local --rows 100000 --extra-per-thousand 10 > sparse-100k-extra.json
```

The default adds eleven legacy or adjacent IDs. The density option adds another ten continuations per 1,000 canonical IDs in the last run. All changes and indexes exist only inside the disposable databases. Each physical arm begins from an independent clone of the same seed. A checkpoint precedes plan and write checks, so WAL includes full-page images when applicable. The comparison runs serially with one local client. Inspect the generic eligible guard's total buffers, index names and catalog overhead before interpreting the read result. The write samples and index sizes apply only to the measured distribution and local PostgreSQL settings.
