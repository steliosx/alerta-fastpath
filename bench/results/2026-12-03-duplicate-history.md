# PostgreSQL writes for unchanged duplicate alerts

Keeping the stored PostgreSQL history array cut WAL by **96%** when a generic or Zabbix duplicate arrived with a 100-entry history. All 96 baseline requests at that depth replaced six TOAST chunks each. All 96 candidate requests retained the original external value. For one-entry histories the arrays stayed inline and WAL differed by less than 0.4%. This change is worth reviewing for sites where frequent duplicates rewrite long histories and generate replication traffic. The HTTP timings provide no reproducible deep-history latency improvement.

| Receiver | History entries | Total WAL in 48 baseline / candidate requests | HTTP median ms, first 24 pairs | HTTP median ms, reversed 24 pairs |
| --- | ---: | ---: | ---: | ---: |
| Generic | 1 | 19,008 / 18,968 B | 28.40 → 26.73 | 24.64 → 22.81 |
| Generic | 100 | 618,968 / 22,000 B | 37.12 → 34.95 | 33.57 → 34.02 |
| Zabbix | 1 | 21,064 / 20,992 B | 24.75 → 27.31 | 26.90 → 25.20 |
| Zabbix | 100 | 622,704 / 23,888 B | 39.84 → 36.47 | 36.40 → 39.08 |

Both runs used PostgreSQL 18.6 and CPython 3.12.16 on a shared laptop. Each started fresh, disk-backed private databases cloned from the same 1,000-row seed plus four real receiver-created alerts. Both arms used the production Fastpath factory. One client posted to authenticated tenant-scoped generic and Zabbix receivers on loopback. Each worker had four threads and four native PostgreSQL pool slots. Two warm-up rounds followed a checkpoint. Each timed interval ended after the full HTTP body arrived. Per-request WAL was measured from the insertion LSN before and after the authenticated write. The benchmark disables autovacuum on the test alerts and their TOAST table. It leaves full-page writes enabled. The samples measure local WAL generation; measuring replay lag or synchronous commit latency would require a replica.

The one-entry histories occupied 208 B and 216 B. The 100-entry histories used 11,255 B and 11,297 B after normal storage compression. Each request checked the binary history digest, duplicate count, fresh receive ID, response content and tenant. The two arms' complete alert representations matched after removing the individually generated last receive ID and time. A genuine value-change event appended under the normal 100-entry limit and retained the correct prior 99 entries. A real `UPDATE OF history` trigger fired once in each unchanged and changed case in both arms. Sixty binary comparisons covered NULL and empty arrays, NULL elements, shifted bounds, multiple dimensions, oversize arrays and six limits. A second writer waited on the row while the first replaced a short history with a longer one, then correctly truncated the newly committed history.

The implementation keeps the original array for a same-state duplicate only when the normal slice would preserve the full one-dimensional, one-based array. The bounds are checked on the current row during its UPDATE. The history column remains in the assignment so triggers continue to see the update. Actual additions, shorter configured limits, nonstandard bounds and nonstandard limit forms retain the ordinary slice. Logical history stays available to plugins and the API. PostgreSQL's physical TOAST locator now normally stays stable for the canonical unchanged case.

The exact control was `f2caa7c2f9246040aea1c8f18960d3165227f2b6`. The forward run used `812390ed9d05a1e17a7049af97577458432ec77f` and the reverse run `0c569e331a6eeb1b415d13a6a6fd07644692ccef`, with identical application code. The candidate passed 68 offline tests with eight gated tests skipped. All four existing PostgreSQL ingest storm, action and hook tests passed in a separate disposable run.

## Reproduce

Use the project virtual environment, PostgreSQL 18 binaries and a disk-backed temporary directory. The shared lab bootstrap requires PgBouncer on PATH. The trial uses direct native pooled PostgreSQL connections.

```sh
python bench/duplicate_history_trial.py --disposable-local --pairs 24 > forward.json
python bench/duplicate_history_trial.py --disposable-local --pairs 24 --reverse > reverse.json
```

The raw reports contain every request duration and WAL measurement, HTTP body size, TOAST replacement result, live chunk count, SHA-256 of the binary history and correctness gates. [Forward run](2026-12-03-duplicate-history-forward.json.gz) · [Reverse run](2026-12-03-duplicate-history-reverse.json.gz)

A follow-up used an actual physical standby and a calibrated 128 KiB/s WAL channel to measure the replay gap after identical authenticated bursts. [Physical replica measurements](2026-12-03-duplicate-replay.md)
