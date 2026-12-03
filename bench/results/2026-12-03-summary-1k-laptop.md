# Flapping and standing summaries on 1,000 alerts

On this single-site PostgreSQL 18.6 laptop, keeping a severity-history count per alert made the two administrator queries about 1.7–1.8 times as fast in Fastpath. Tenant-scoped reads gained less. Keeping the counts cost **208 KiB** and **6.33% more WAL** across the 260 changes in the fixture. The next useful measurement is the time an operator or sender spends waiting for a write under concurrent load.

| SQL source and scope | Summary | Existing | Count during read | Stored count |
| --- | --- | ---: | ---: | ---: |
| Fastpath, all alerts | Flapping | 4.600 ms | 7.523 ms | 2.671 ms |
| Fastpath, all alerts | Standing | 4.027 ms | 7.659 ms | 2.239 ms |
| Fastpath, one tenant | Flapping | 0.908 ms | 1.379 ms | 0.810 ms |
| Fastpath, one tenant | Standing | 1.389 ms | 2.753 ms | 1.300 ms |
| Stock, all alerts | Flapping | 3.764 ms | 6.062 ms | 2.232 ms |
| Stock, all alerts | Standing | 3.965 ms | 7.435 ms | 2.405 ms |

Each cell is the median of three PostgreSQL execution times for a top-ten query after the fixture mutations. Compare forms within a row. There is no HTTP or WAN traffic in this measurement. All raw timing samples, remaining query scopes, correctness counts and WAL breakdowns are in the [results JSON](2026-12-03-summary-1k-laptop.json).

On fresh databases the harness compared complete groups, counts, lifetime, tenant drill-down IDs and the ordered top-ten scores before and after mutations. All ten Fastpath cases and all eight supported stock cases passed. Stock has no service grouping. The mutations covered new and truncated history, duplicates, late events, ownership transfers, deletion and insertion. Both clones received 260 single-commit changes. Count maintenance increased WAL record bytes from 553,008 to 588,008 with full-page writes disabled for this disposable cluster.

The read-time SQL expresses one correlated count, but PostgreSQL can execute it more than once. A separate post-mutation Fastpath plan for the all-alert flapping query reported three count subplans with 1,000, 814 and 814 executions. The standing query reported four with 1,000, 814, 814 and 814. This explains why moving the count into a subquery did not produce the expected saving in this fixture.

## Reproduce

Use the Fastpath PR #10 harness at `288bfe3dfebef78aa8db52b8d0e598147c92c02d`, its locked Python dependencies and local PostgreSQL tools. Both commands create and clean up a separate disposable cluster. The second command imports stock Alerta’s query definitions from Git. Both use the same database schema blob.

```sh
python -m unittest fastpath_tests.test_summary_trial
python bench/summary_trial.py --disposable-local --rows 1000 --samples 3
python bench/summary_trial.py --disposable-local --rows 1000 --samples 3 --source-commit ed6795f5515b4aee264535214e05400fa332f0e1
```
