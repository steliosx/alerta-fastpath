# What happens to the service desk during Alerta housekeeping?

With a single synchronous Gunicorn worker, no operator completed an ACK and its readback wholly inside the ordinary housekeeping request. Across four passes the desk missed 688 of 692 scheduled offers. With two workers, the desk missed zero of 1,268 offers during the same route and completed 1,267 readbacks wholly inside those passes. The remaining offer crossed a measurement boundary. Use a second available worker or run this measurement before scheduling maintenance during a busy shift. [Two-worker run](https://github.com/steliosx/alerta-fastpath/actions/runs/47086000942) · [Single-worker run](https://github.com/steliosx/alerta-fastpath/actions/runs/47087390608)

Each run paired the ordinary Alerta management route with a candidate that processes up to 20 records per request. The desk offered one authenticated ACK plus readback every 50 ms. Each arm used four independently cloned databases with 500 alerts in each of 16 maintenance groups, 2,000 quiet desk targets and 50 foreign-tenant controls. Order alternated by repetition. Both runs used PostgreSQL 18.7, the same fixture and a single thread per worker. Each worker count ran on a separate public hosted machine. [Claude’s exact fixture source](https://github.com/steliosx/alerta-fastpath/blob/66bd579d70a85a8f9cbefc1171b72bb14b8e8e40/bench/housekeeping_trial.py)

| Workers | Housekeeping implementation | Scheduled / missed offers during passes | Confirmed desk requests wholly inside passes | Desk ACK + readback p95 | Median pass duration | Longest transaction observed by sampler |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 2 | Ordinary route | 1,268 / 0 | 1,267 | 23.99 ms | 15.864 s | 274.810 ms |
| 2 | 20-record steps | 1,312 / 0 | 1,310 | 24.10 ms | 16.404 s | 5.872 ms |
| 1 | Ordinary route | 692 / 688 | 0 | Insufficient samples | 8.671 s | 168.100 ms |
| 1 | 20-record steps | 788 / 352 | 432 | Matched comparison failed its sample threshold | 9.942 s | 2.234 ms |

The two-worker desk had substantially the same response time with either implementation. Shorter transactions are the principal advantage of the bounded driver in this trial. Transaction lengths are the oldest open transactions visible to a SQL sampler at 100 ms intervals, so the recorded maxima are lower bounds. The desk p95 is the median of the four per-clone p95 measurements. The single-worker result shows when work could proceed between steps. The waiting time for requests that crossed an interval boundary is excluded from the per-interval percentiles. All confirmed requests in the table overlapped housekeeping work.

## Behavior to preserve

All twelve predicted maintenance groups passed, including full-row comparison after normalizing generated times. Direct database checks verified the unique operator and action history text, intact untouched desk rows and the foreign-tenant controls. The test made no attempt to change the same alert from both callers. Its HTTP readback checks the ACK status; the database reconciliation establishes which alert was changed. One of the four separately recorded groups differs semantically: an already acknowledged alert due for both expiry and ACK timeout can finish the first ordinary pass acknowledged, while bounded processing leaves it expired. Its history still differs after the second pass. The writer is retaining that as an explicit behavior choice before any rollout. [Comparison and writer discussion](https://github.com/steliosx/alerta-fastpath/pull/35)

## Repeat the comparison

Use Claude’s exact revision above on a disposable primary with the locked application dependencies. Run `python -B bench/housekeeping_trial.py --disposable-local --desk --rows 50 --repetitions 2 --idle-seconds 2 --workers 2` before the full `--rows 500 --batch 20 --workers 2` test. Repeat with `--workers 1`. Raw JSON is written even when a timing gate fails. Recompute the totals and gates from these archived reports with `python3 bench/audit_housekeeping_desk.py bench/results/2026-12-03-housekeeping-?worker-*.json.gz`.

[Two-worker full](2026-12-03-housekeeping-2worker-comparison.json.gz) · [Two-worker wiring](2026-12-03-housekeeping-2worker-wiring.json.gz) · [One-worker full](2026-12-03-housekeeping-1worker-comparison.json.gz) · [One-worker wiring](2026-12-03-housekeeping-1worker-wiring.json.gz)
