# Can one SELECT preserve the legacy history pair?

**The materialized variant matched all 384 same-layout comparisons and all 20 authenticated HTTP cases on PostgreSQL 18.7.** It returned up to two rows with a single statement, including when timestamps tied. A standalone `LIMIT 2` changed the inputs to the alarm transition in 259 of 384 comparisons. Reversing only the physical heap order changed the original query's chosen pair in 39 of 192 comparisons. For example, in one logically identical two-parent case the original query read the current/previous states as shelved/shelved on one layout and open/ack on the other.

The original orders solely by timestamp. The observed matches do not establish that a different PostgreSQL planner, version or parallel execution will select the same tied pair. Keep the unmodified legacy query on the tied path when preserving that specific lookup is required. Adopting a deterministic tie-breaker would require a state-machine decision because it can change the chosen current and previous entries. [PostgreSQL LIMIT and ordering](https://www.postgresql.org/docs/18/queries-limit.html) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47050500041) · [Raw samples, comparisons and plans](2026-12-03-materialized-transition-pair.json.gz).

## What the database did

The experiment wraps the unchanged 100-row lookup, including its predicates, projection and original ORDER BY. The outer SELECT reads only two CTE rows. This uses a single statement snapshot and eliminates the second transition-history query on a tie. Authentication, the rest of the request's SQL and the mutation still run separately.

```sql
WITH ranked AS MATERIALIZED (
    /* original transition-history SELECT, scoped to resource, event and tenant */
    ... ORDER BY update_time DESC LIMIT 100 OFFSET 0
)
SELECT * FROM ranked LIMIT 2 OFFSET 0;
```

For a three-parent, 300-candidate case the original and wrapped sorts both used a 102 kB top-N heapsort. Both consumed all 300 inputs. The unwrapped plan emitted 100 rows. The CTE scan and outer limit requested only two rows from the inner plan. The bare two-row query used 25 kB despite having the same reported sort method. EXPLAIN reports output demand and sort memory, without directly exposing the internal heap bound. The raw file has 27 plans across stock, forced sequential and forced index settings.

## Installed application comparison

Each arm ran on its own wheel and cloned database. The 100,000-alert fixture exercised scoped Zabbix duplicates, operator ACK and Zabbix recovery. It checked the entire normalized durable alert, the ordered history, cross-tenant isolation and first-two wire hashes. Samples used 20 timed requests per arm and case in rotating order. Packet counts came from a separate untimed PostgreSQL protocol observation. These warmed loopback timings measure one runner and contain no WAN delay.

| Wide history case | Original DataRow bytes | Three-row probe DataRow bytes | Materialized DataRow bytes | Median HTTP ms, original / probe / materialized |
|---|---:|---:|---:|---|
| Distinct timestamps, duplicate | 390,692 | 11,718 | 7,812 | 6.50 / 6.01 / 6.34 |
| Distinct timestamps, ACK | 390,692 | 11,718 | 7,812 | 13.36 / 12.95 / 13.37 |
| First two tied, ACK | 390,692 | 402,410 | 7,812 | 13.83 / 14.35 / 13.55 |
| Second and third tied, ACK | 390,792 | 402,513 | 7,814 | 13.36 / 14.23 / 13.13 |
| NULL tie, ACK | 390,554 | 402,231 | 7,772 | 13.53 / 14.13 / 13.00 |
| Two correlated 121-entry parents, ACK | 340,892 | 351,116 | 6,816 | 14.67 / 14.99 / 14.28 |

## Differential test

The trial used 64 fixed random seeds, two heaps with equality checked over all logical fields, and three serial planner settings. Cases include empty or NULL history arrays, NULL or equal times, distinct times, repeated values, zero to many matches, mixed parent widths, different statuses/timeouts, correlated parents, foreign tenants, and per-parent slices of longer stored histories. A single read-only repeatable-read transaction compared the exact control query, a repeated control, the bare LIMIT 2 and the materialized variant. For the 384 same-layout cases, repeated controls had zero pair differences. The bare-limit negative control changed both raw row identities and transition inputs in 259 cases. The wrapper changed neither. This fixture evaluated serial scans, local PostgreSQL and these particular distributions.

The materialized build is a default-off experiment on exact product `8ded561eca8f5997e91693d6c96e8222da2d53d5`. The control and probe wheels use `4277a04969847153e88880839db7a62089ea5a07` and `e9fb41d5351b93972ed9d6a56172c72c824a650c`. The decompressed raw JSON is 80,766 bytes with SHA-256 `625d9bf0239d4252cdb0b33ba764b05f822a77da4c1c70fe7ecab66e8ce08edf`. [Reproduction harness](https://github.com/steliosx/alerta-fastpath/tree/c55d5f569e40cf9d5a7bdc6d01fdf0c510128fa9/bench/transition_read).
