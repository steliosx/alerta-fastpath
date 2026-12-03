# How to judge Fastpath

Start with three independent databases restored from the same analyzed template. Compare released Alerta, tuned released Alerta, and Fastpath with identical tuning. Pin source commits, plugin versions, indexes, collation, workers, request concurrency, payloads, authentication, resources and network. Rotate the arm order over at least three repetitions. Keep raw JSON, failures, sample counts and tail latencies. An independent reader must be able to reproduce the workload and its correctness checks.

## First target

In the earlier 100,000-alert, eight-client hosted test, stock Alerta processed 99.4 duplicate writes/s (p99 142.22 ms). The index-only stock arm reached 311.8/s (38.87 ms). A separately measured add-on plus index reached 601.1/s (20.37 ms). Those numbers belong to the original workload, default plugins and runner. Its 10× threshold would be 994/s on a matched repeat. Measure a fresh stock control on every new host. The starter HTTP runner is a separate benchmark; its throughput must use its own control. [Published experiment and inputs](https://github.com/steliosx/alrust/blob/b298edece349eea50b3c1f2346e7654c5bde5be2/docs/performance/2026-11-25-pgtune-index-bench.md)

Measure the ID-prefix index separately from application changes. Next profile transaction counts and time spent in plugin hooks, SQL and JSON serialization. Prioritize changes that remove an extra database round trip without skipping a hook or changing committed results. Include cold and warm paths. Compare mixed reads/writes and both sites alongside any headline.

## Compatibility and security gates

| Case | Evidence required before rollout |
| --- | --- |
| Custom Python plugins | Replay representative pre/post hooks, modifications, rejection, timeout, history, errors and outbound delivery. Treat in-process Python plugins as trusted code. Confirm packaging and entry-point discovery in an installed wheel. |
| Integrations | Replay Zabbix 7.0.25+ events, the generic inbound mapper with a Veeam ONE example, and the generic outbound webhook. Capture request, committed row and expected outbound effect using synthetic data. These are qualification targets. |
| Deduplication and correlation | Verify IDs, duplicate count, history, concurrent retries and correlation with multiple matches. Use stock Python outcomes as the reference and document any intentional difference separately. |
| Search and access control | Same-customer decoy missing the third term, foreign-customer exact match, list/count agreement, direct-ID access, restricted readers, expired and revoked keys. Exercise stock and representative plugins. |
| Operations | Bound request cost, review key management and log redaction, check dependencies, exercise both failover directions, confirm recovery on both sites and measure async loss. |

A passing HTTP status alone earns no throughput result. Report accepted, persisted and mismatched writes separately. Report per-workload gains, error rate and p99 alongside the baseline; show costs in CPU, WAL and connections. Keep release notes clear about any workload that regresses.

## Reproduce the PostgreSQL acceptance test

Use a fresh disposable database and role both named `fastpath_smoke` on `127.0.0.1:55432`, owned by the test role. The harness checks the database, login and empty public schema before writing. With the virtual environment activated, supply its temporary password in `FASTPATH_SMOKE_PASSWORD` and run:

```sh
FASTPATH_POSTGRES_SMOKE=1 python -I -m unittest discover -v -s fastpath_tests -p test_postgres_smoke.py
```

Isolated Python imports the installed wheel for this test. Recreate the disposable database for another run. The manually dispatched GitHub workflow provisions its own service and runs the same test.

## Operator history across sites

For a remote service desk, compare the cost of opening a connection, generating the JSON, and transferring the encoded body. The tenant-scoped trial covers two database sizes and both short and long history pages. [Authenticated history over a calibrated WAN](history-wan.md)
