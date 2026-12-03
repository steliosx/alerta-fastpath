# Benchmark results

[Python response rendering on 100,000 alerts](2026-12-03-history-rendering.md) compares median and tail latency on three hosted runners. [Sustained history and receiver traffic](2026-12-03-sustained-render.md) adds fixed-rate traffic, per-round tails and serving-worker CPU.

[Service-desk, WAN placement and essential integration benchmarks](2026-12-02-operator-shift.md)

[Bulk acknowledgements on PostgreSQL](../../docs/operator-queue.md#following-a-bulk-action-to-completion) covers worker completion, API-key revocation, crash recovery and foreground latency during a 640-alert job.

The [pooling and request-flow report](2026-12-02-pooling.md) compares eight authenticated operations on a capped laptop and a standard public GitHub runner. It includes query plans and the WAL cost of optional dashboard indexes.

## Bootstrap verification, 2 December 2026

Candidate source commit `a6263944d963aea75ddcc16ef8145671cd87d9a1`. The bootstrap smoke run used identical application bytes before the OAuth fixture strings were replaced. A clean Git archive built and installed as `alerta-fastpath 9.1.0+fastpath.1`. All 111 files under the packaged `alerta/` tree matched the source bytes. The environment used CPython 3.12.16 on Linux x86_64, Gunicorn 27.0.1 and PostgreSQL 18.6. The other two arms used the pinned stock Alerta 9.1.0 source in a separate virtual environment with the same runtime locks.

| Check | Local result |
| --- | --- |
| Fastpath offline suite | 29 passed. The database test was exercised separately. |
| Inherited PostgreSQL parser suite | 12 passed. |
| Installed-wheel test against fresh PostgreSQL | 1 passed. Authenticated creation, persisted deduplication, three-term search with a decoy, cross-tenant filtering and direct-ID denial, anonymous refusal and immediate revocation. |

The ten inherited provider tests also passed against a fresh PostgreSQL 18.6 database using the sanitized OAuth fixtures and mocked identity providers.

### First driver run

Each API used one Gunicorn worker with two threads. The database template contained a disposable scoped API key and zero prior alerts. Stock used the upstream indexes. Tuned stock and Fastpath both added the ID-prefix index. All three used the default plugins, direct loopback HTTP and three separate database clones on one host, without PgBouncer or WAN emulation.

The driver used two clients, one seed and one warm-up duplicate per client, four measured duplicates per arm, and a 15-second arm budget. All three arms accepted all four measured writes and independently returned exactly two stored alerts and six duplicates including warm-up. There were zero HTTP or correctness errors. The instances were stopped after the run.

[Raw driver output](2026-12-02-bootstrap-smoke.json), SHA-256 `c7c3b828a385e95ad98f084c8756800e5b09866dead620aa1a532a4ef88796c8`. This sample establishes that the runner can distinguish and verify all three live arms. Four timed requests cannot support a throughput or tail-latency conclusion. The next experiment uses matched 100,000-row templates, eight clients, rotated arm order and at least three repetitions. [Method and controls](../../docs/evaluation.md)
