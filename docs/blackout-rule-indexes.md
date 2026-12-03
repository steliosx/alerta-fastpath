# Choosing a blackout-rule index for retained policies

A delayed alert uses its creation time to decide whether a blackout applies. After years of policy retention, the cost of that query depends on how many past or long-lived rules are plausible matches. This experiment sends synthetic authenticated alerts through the existing remote-IP, reject, heartbeat, blackout and forwarder plugins. The forwarder has no external destination. A suppressed receipt must return its submitted ID with HTTP 202 and leave no alert row. An admitted receipt must return HTTP 201 and store the expected original ID, latest receipt ID, customer, event, open status and duplicate count.

Four arms use separate clones of identical data and the same pinned Fastpath application. Stock has the existing primary key. Each of the other arms adds one index. The B-trees use the shipped query. The GiST arm adds one range-containment condition in a disposable application export and keeps every original predicate and its `LIMIT 1`.

| Arm | Optional indexed values |
| --- | --- |
| Stock | Existing blackout primary key |
| Time B-tree | Environment, end time, start time |
| Event B-tree | Environment, event, end time, start time |
| Interval GiST | The half-open timestamp range from start to end |

The interval expression constructs `tsrange(start_time, end_time, '[)')` only for rules with `start_time < end_time`. It indexes an empty range for reversed and zero-length windows. Existing scalar time comparisons already exclude these windows. The additional predicate runs only for the naive UTC datetimes produced by the ordinary HTTP parser. A timezone-aware datetime supplied by a custom hook keeps the original lookup. The range candidate requires an application-query change as well as an expression index. [PostgreSQL range indexes](https://www.postgresql.org/docs/16/rangetypes.html#RANGETYPES-INDEXING)

## Reproduce

```sh
.venv/bin/python -m unittest discover -s bench -p test_blackout_retention.py -v
FASTPATH_PG_BINDIR=/usr/lib/postgresql/16/bin .venv/bin/python bench/blackout_retention.py \
  --disposable-local --rules 100000 --samples 24 --repetitions 2 > blackout.json
```

The disposable cluster binds a private Unix socket. One loopback Gunicorn worker uses four threads and a four-slot native pool. The sender submits one alert at a time. The smaller smoke uses `--rules 1000 --samples 2 --repetitions 1`.

The first distribution spreads short-lived policies over time and also includes future and currently active policies. In the second distribution, 80% of the generated intervals overlap both the recent and historical event times. Both have common events, selective events, globals, tenant rules, wildcard fields and six named control rules. The fixture rotates 13 actual HTTP cases each round, discards the first round's timings and reverses arm order on the second repetition. PostgreSQL also returns every matching policy ID with customer views enabled and disabled. Counts and digests must match stock in each case. For plan evidence it separately executes the actual generated existence query under `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)`.

Each clone also measures index build time, build WAL, index bytes and the WAL and duration of three committed policy lifecycle batches. Each batch inserts, reschedules or deletes 1,024 synthetic policy rows. The write figures include full-page images after a checkpoint. Delete timing excludes future vacuuming. HTTP timings measure the sender and complete synthetic plugin path on one hosted runner. The full distributions in the report can be reweighted against the proportion of recent, delayed, suppressed and admitted alerts in a deployment.

## Hosted PostgreSQL 16.16 results

The first two distributions each used 100,006 rules and only 249 generated event wildcards. For 48 measured requests per cell across the forward and reverse orders, the table gives p50 / p95 HTTP response times in milliseconds. Each failure to match a rule admits and persists an alert. The recent global match suppresses the receipt and writes no alert. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47049395832) · [Raw samples, plans and write costs](../bench/results/2026-12-03-retained-blackout-rules.json.gz)

| Rules and request | Stock | Time B-tree | Event B-tree | Interval GiST |
| --- | ---: | ---: | ---: | ---: |
| Retained, recent miss | 10.40 / 11.21 | 3.86 / 4.08 | 3.28 / 3.40 | 4.10 / 4.36 |
| Retained, delayed miss | 10.10 / 11.08 | 10.67 / 11.57 | 3.28 / 3.38 | 3.42 / 3.74 |
| Retained, recent global match | 2.62 / 2.88 | 2.54 / 2.69 | 2.59 / 2.78 | 3.02 / 3.25 |
| Overlapping, recent miss | 11.93 / 12.67 | 11.93 / 12.38 | 3.30 / 3.46 | 11.90 / 12.30 |
| Overlapping, delayed miss | 11.90 / 12.76 | 11.94 / 12.43 | 3.34 / 3.52 | 11.95 / 12.34 |
| Overlapping, recent global match | 2.56 / 2.96 | 2.62 / 2.81 | 2.50 / 2.67 | 2.59 / 2.77 |

For recent misses the event B-tree reduced plan buffer accesses from 2,321 to 9 on retained policies and to 156 on overlapping policies. Its two per-order medians on overlapping policies were 3.29 and 3.31 ms. The event field gave the planner a selective equality condition even while the time ranges covered most rules. GiST was useful for sparse historical intervals. Its six buffer accesses on the retained historical miss were comparable to the event B-tree's seven, but it visited all 2,321 blocks on both overlapping misses.

The event B-tree occupied 5.67 MiB on the retained distribution and 2.86 MiB on the overlapping distribution. Building it took 75–78 ms in these disposable databases. Across the two retained-data orders, adding 1,024 policies took 12.20–12.70 ms with the event B-tree and 8.43–8.47 ms with stock. Insert WAL rose by about 166 KiB. Rescheduling those policies took 15.14–15.27 ms with the event B-tree and 11.09–12.07 ms with stock, with about 155 KiB additional WAL. The interval index on retained rules occupied 8.28 MiB, took 1.61–1.62 seconds to build and increased the same insert batch time to 26.34–26.53 ms.

### A frequent wildcard changes the result

A separate panel used 100,007 rules. There were 40,001 wildcard event rules, 14,290 global rules and 80,004 simultaneously active intervals at the recent event time. Most wildcard event rules selected individual resources. A positive wildcard control matched an east alert and allowed the same event from west. All 30 scoped and unscoped matching-policy ID sets and the independently checked HTTP storage results agreed with stock in every arm. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47049666870) · [Raw data](../bench/results/2026-12-03-wildcard-blackout-rules.json.gz)

All four arms scanned 2,326 blocks for recent misses. Whole-request p50 was 17.90 ms on stock, 18.15 ms with the time B-tree, 17.57 ms with the event B-tree and 18.19 ms with the interval index. Each ran on the same hosted machine within this panel. Absolute times between different hosted runs include hardware and scheduling variation.

A second test on the wildcard-heavy data tried a B-tree that included resource and a compound expression index with separate `coalesce(event,'')` and `coalesce(resource,'')` probes. It kept the original wildcard predicates to disambiguate legitimate empty strings. Both still scanned 2,326 blocks on misses. Stock p50 was 11.98 ms, compared with 11.92 ms for the ordinary compound B-tree and 12.06 ms for the coalesced prefilter. These alternatives added index storage and policy-write overhead. Extra controls covered literal empty strings, null inputs, punctuation and cross-customer lookups. [Compound control run](https://github.com/steliosx/alerta-fastpath/actions/runs/47050331245) · [Raw plans and samples](../bench/results/2026-12-03-compound-blackout-rules.json.gz)

### When a wildcard event normally names a resource

The final panel indexed the nullable two-element value `ARRAY[event,resource]` as a single B-tree key after environment and ahead of end and start time. A disposable lookup probes four combinations: specific event and resource, specific event with any resource, any event with a specific resource, and both wildcards. The original time, environment, event, resource, service, group, tags, origin and customer predicates still decide every match. The index distinguishes SQL nulls from empty strings. The extra predicate is limited to ordinary text or null values.

| Wildcard-heavy request | Stock p50 / p95, ms | Same index, original SQL | Index plus four probes |
| --- | ---: | ---: | ---: |
| Recent miss | 17.51 / 19.06 | 17.56 / 19.91 | **4.73 / 5.75** |
| Delayed miss | 17.45 / 18.98 | 17.05 / 18.14 | **4.83 / 5.41** |
| West-only rule, receipt from east | 17.56 / 18.66 | 17.02 / 18.21 | **4.79 / 5.45** |
| Recent global match | 3.75 / 4.06 | 3.77 / 4.13 | 3.70 / 4.11 |

On the recent miss the two trial-order medians were 4.72 and 4.75 ms with the four probes. PostgreSQL combined four index probes and visited 13 buffers. Stock and the unchanged-query control each visited 2,326. On the historical miss the candidate visited 12 buffers. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47050870482) · [Samples, exact matched-rule digests and plans](../bench/results/2026-12-03-paired-blackout-rules.json.gz)

The index was 10.05 MiB on 100,011 rules. Inserting 1,024 policies took 14.02–16.66 ms compared with 9.17–9.90 ms for stock and added about 253 KiB of WAL. Rescheduling the same policies took 19.45–20.10 ms compared with 13.89–13.93 ms, with about 204 KiB additional WAL. The final count of successful and suppressed receipts and their complete stored alert state matched stock in both orders. Each order also checked 46 combinations of scoped/unscoped rule sets, including empty and null values, punctuation, a matching wildcard and the same wildcard under a disallowed customer.

## How to choose

- For a large retained rule table with mostly named events, benchmark the ordinary `(environment,event,end_time,start_time)` B-tree first. It works with the existing application. Reweight the measured misses and hits using the desk's actual alert mix.
- When events are often wildcards but rules name individual resources, try the joint-key branch in a disposable copy. Include local rule lengths and the proportion of policies that wildcard *both* fields. Rules matching both wildcard keys, but rejected on service, origin or tags, remain candidates requiring an ordinary recheck. The specialized query and expression index should be evaluated together.
- For small tables, a high proportion of immediately matched blackouts or frequent policy rescheduling, compare the existing scan before adding index maintenance. A broad global match in these trials was already close to the plugin and HTTP cost. Keep the evaluation on the deployment's PostgreSQL version and actual tenant, retention and overlap distributions.

Across the four full hosted runs, 40 fresh database clones processed 14,200 synthetic HTTP receipts including warmups. In every arm each admitted alert and each suppression reconciled with the independent stored-state oracle. The measurements cover sequential loopback intake, two customer scopes and the shipped core plugins with external forwarding disabled. Production rollout, mixed concurrent policy updates, large or unusual field lengths and custom hook behavior require separate evidence. No product migration or global index is included.

Run the same command above with `--wildcard-overlap`, `--compound` or `--array-lookup` for the three follow-ups. The manual workflow accepts `blackout_index=full`, `wildcard`, `compound` or `pairs`. [Pinned application](https://github.com/steliosx/alerta-fastpath/tree/b8bd741adaecc9a5a2874ee0d7c83933a8f73173) · [Driver](../bench/blackout_retention.py)
