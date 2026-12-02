# History and flapping reports on the operator desk

A global latest-ten feed and a single alert’s history have different access patterns. With 10,000 synthetic alerts on PostgreSQL 18.6, indexing individual occurrences sped up the global feed from 129.1 to 0.44 ms. The existing bounded array was faster for an open alert with eight entries. The separate per-alert count of severity occurrences improved ranked reports at a much smaller storage and replication cost. [10,000-alert measurements](../bench/results/2026-12-02-operator-history-10k-laptop.json) · [1,000-alert measurements](../bench/results/2026-12-02-operator-history-1k-laptop.json)

| Desk operation at 10,000 alerts | Existing arrays, median ms | Lab projection, median ms |
| --- | ---: | ---: |
| Latest 10, authorized for all customers | 129.07 | 0.44 |
| Latest 10, one customer | 46.64 | 0.50 |
| Latest 100, one customer | 47.47 | 1.00 |
| One customer's exact resource, eight entries | 0.29 | 0.44 |
| Customer's flapping ranking, including resources | 99.46 | 14.48 |
| Drill into one flapping group | 16.18 | 4.45 |
| Customer's standing ranking, including resources | 101.96 | 15.17 |
| Drill into one standing group | 16.38 | 4.34 |

The normalized history table and its indexes used 107.2 MB for 211,366 entries. The complete alerts table and its indexes used 18.2 MB. Replacing one parent's projected entries after every append produced a median of 15,536 WAL bytes per commit, versus 776 for the array-only design. Median write time rose from 8.21 to 9.07 ms. This rebuild strategy would add substantial traffic to asynchronous replication. Test incremental maintenance or a separate, explicitly freshness-bounded reporting feed before adopting a global occurrence index.

For the ranking queries, a table of severity-occurrence counts took 1.55 MB. Updating just that table alongside the alert used a median of 924 WAL bytes per commit, with an 8.31 ms median write. The SQL still expands service values and returns the complete matching resource drilldown. That preserves the existing weighting of counts, duplicate totals and standing lifetime when an alert has multiple service values or severity changes. A per-alert count is the stronger candidate for a first independent implementation trial. The application continues to use its own authoritative history.

## Repeat the experiment

```sh
.venv/bin/python bench/desk_history_probe.py --disposable-local --rows 10000 --repetitions 9
```

Use the PostgreSQL, PgBouncer binary and locked Python setup from the [local desk trials](operator-console.md#run-a-two-desk-browser-trial). The driver creates three disposable database clones and applies the two projection designs only inside the lab. It times SQL execution and Python decoding through a single warm database connection, alternates read order and rotates write order. It measures ten read shapes before and after 60 committed appends per arm, half on one busy alert. Nine timed samples give medians and observed tails for this run. They do not establish a production p95. Fixtures include multiple customers, unassigned customers, duplicate service names, empty and null histories, repeated history IDs, timestamp ties, late arrivals and arrays exceeding the public history limit.

Both designs returned identical ordered fields for every checked read, including after tenant transfers, a deletion, a changed event/service group and out-of-order arrivals. The history comparison uses the first 100 stored entries per alert and sorts by occurrence time, then by alert ID and position to resolve ties consistently. Ranking includes all severity transitions in pre-existing arrays longer than 100. The array baseline returns only the fields consumed by the view. The inherited HTTP route also selects the whole array before discarding it during model construction. Real authentication, browser rendering, competing writers, paging across concurrent mutations and replica delay need separate tests. WAL records are measured from cluster insert positions around each individual commit on the disposable instance. [SQL, fixtures and checks](../bench/desk_history_probe.py)
