# Alert intake with service-desk blackout rules

A late receipt should be checked against the policy in force at the time the alert was created. A duplicate should preserve the original alert ID and a recovery should close that same record. This trial measures the time to reach each outcome over HTTP and checks the persisted rows from a second PostgreSQL connection.

Run `.venv/bin/python bench/intake_policy_trial.py --disposable-local --rules 12000 --samples 16 --repetitions 2` in the checkout being evaluated. The runner creates a private PostgreSQL cluster with `pg_stat_statements` preloaded and fresh database clones. It compares the candidate Git HEAD with baseline `f61981bf5da353cfeb117b45bed465ac76e0bd9e`. The laptop trial uses PostgreSQL 18.6, a loopback Gunicorn worker with four threads, one sequential sender per phase, and 1,000 pre-existing alerts.

The configured plugins are remote IP, reject, heartbeat, blackout and forwarder. The forwarder has an empty destination list, so the trial pays the cost of routing and invoking the core hooks without including a remote system. The database checks reconcile tenant, tags, alert and receipt IDs, severity, status, duplicate count, repeat flag, ordered history types and the remote-IP attribute. Both revisions receive the same deterministic IDs.

The fixture has active and expired rules, both tenant-specific and global, plus two rules for exact boundary checks. A matched blackout returns HTTP 202 with the submitted receipt ID and creates no alert. Timing captures a complete HTTP response. The per-phase WAL position delta includes credential accounting and server metrics. The per-phase SQL breakdown covers alert, blackout, credential and metric statements plus the first-receipt advisory lock. Transaction control and connection setup are outside that SQL breakdown. Host CPU and storage are shared, so compare the two repetitions, SQL counts and WAL together.

## PostgreSQL 18.6 laptop result

Candidate `35c73f5fc7582dd1c4d7b635f19e7566aeee1852` and the baseline each received two passes in opposite order. Across 704 measured HTTP receipts, both revisions produced the same state after each phase. The table shows per-request HTTP medians by repetition. Counted application SQL calls and alert updates per request come from PostgreSQL. The count includes authentication and metrics, so the update column isolates writes to the alerts table.

| Receipt | HTTP median, baseline → candidate, pass 1 | HTTP median, baseline → candidate, pass 2 | SQL calls | Alert updates |
| --- | ---: | ---: | ---: | ---: |
| New major alert | 49.41 → 34.59 ms | 57.01 → 33.12 ms | 9 → 8 | 2 → 0 |
| Duplicate, same value and severity | 53.57 → 39.47 ms | 53.89 → 33.64 ms | 9 → 7 | 3 → 1 |
| Correlated recovery | 73.41 → 36.20 ms | 70.88 → 34.94 ms | 13 → 10 | 5 → 3 |

The new receipt stored an open alert with its original and latest receipt IDs equal, one `new` history entry and duplicate count zero. The duplicate preserved the original ID, advanced the latest receipt ID, incremented duplicate count to one and kept the existing history. The normal-severity recovery retained the original ID, closed the alert, reset duplicate count to zero and recorded `severity` before `new` in newest-first history. The included forwarder returns the alert even with no destinations. Its unchanged metadata no longer causes two further alert updates. These are whole-revision comparisons, so the wall-time benefit includes the other intake changes at this candidate.

### Blackout decisions

Each pass contained 2,000 active and 2,000 expired rules per customer for east and west, plus 2,000 active and 2,000 expired global rules, one additional active west rule, and one additional expired global rule. All eight expected policy branches passed.

| Receipt | Expected and observed result |
| --- | --- |
| Current event during a global blackout | HTTP 202, no row stored |
| Current west event during a west-only blackout | HTTP 202, no row stored |
| Same current event from east | HTTP 201, east alert stored |
| Current event matching only an expired rule | HTTP 201, alert stored |
| Late event created during that expired rule | HTTP 202, no row stored |
| Late event created before the current global rule started | HTTP 201, alert stored |
| Event at the exact policy start | HTTP 202, no row stored |
| Event at the exact policy end | HTTP 201, alert stored |

For the broad global match, the baseline returned 400 rows per receipt from PostgreSQL and the candidate returned one. Across 16 receipts the blackout SQL consumed 35.72 and 47.13 ms in the two baseline passes, versus 0.35 and 0.31 ms on the candidate. The corresponding HTTP medians were 33.18 → 34.26 ms and 34.21 → 30.34 ms. The selective west rule still returned one match on both versions, and predicates with no match could still scan the policy table.

Each pass ended with 80 verified alert rows, including the 16 completed recovery flows. Across the 16 recoveries, WAL fell from 36,208 to 28,368 bytes in pass one and from 36,232 to 28,376 in pass two. New and duplicate phases had large outliers in the WAL position deltas. Use a longer production-like write trace to estimate replication volume. This test exercises single-sender correctness with the ordinary core hooks. Installed custom hooks, live forwarding targets, concurrent writer contention and replica replay each require a separate trial. [Complete samples and PostgreSQL counters](../bench/results/2026-12-02-intake-policy-laptop.json)

For sites retaining years of policy history, the 100,000-rule follow-up measures recent and delayed sender traffic alongside index maintenance. It includes time-only policies, overlapping intervals and wildcard events scoped to individual resources. [Choosing a blackout-rule index](blackout-rule-indexes.md)
