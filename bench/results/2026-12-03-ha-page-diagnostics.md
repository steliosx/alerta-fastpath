# Why a healthy two-site desk can show only one worker

After B became the PostgreSQL writer, B's local HAProxy sent all 52 original test pages to B-app1 on each of two runners. A's HAProxy served the same B applications 26/26. Two instrumented repetitions with the original routing gave B-local 26/26 both times. The original archives contain application identities and request times, but no HAProxy health trace. The original cause therefore remains open. The rerun identifies a specific limitation of the benchmark and shows how to distinguish it from a lasting routing fault. [Original study](https://github.com/steliosx/alerta-fastpath/blob/7075b3e345d14b40228b222857f4a90ea3ff09cf/bench/results/2026-12-03-ha-page-placement.md) · [Diagnostic run](https://github.com/steliosx/alerta-fastpath/actions/runs/47089230230)

## A local desk can finish before a second health check

Each site's synthetic desk issued its own requests sequentially. While B was primary, the 104 original B-desk calls spent a total of **0.601 s** and **0.752 s** inside HTTP on the two machines. The corresponding remote A desk spent **30.978 s** and **30.659 s**. The original totals exclude client-side work between requests. In the instrumented rerun, the measured wall-clock spans from B's first to last ingress page were **0.918 s** and **0.535 s**. HAProxy checked application health every two seconds and required two successes to restore a server. Both local samples could therefore finish inside one check interval.

| B-primary phase | Local B HAProxy, B-app1 / B-app2 | Remote A HAProxy, B-app1 / B-app2 |
| --- | ---: | ---: |
| Original, coherent on slot 1 | 52 / 0 | 26 / 26 |
| Original, coherent on slot 2 | 52 / 0 | 26 / 26 |
| Diagnostic, coherent on slot 1 | 26 / 26 | 26 / 26 |
| Diagnostic, coherent on slot 2 | 26 / 26 | 27 / 25 |

On the second diagnostic runner, A's checks of B-app2 saw HTTP 500 and 503 during the A→B switch. Its runtime state reached `DOWN` and then `DOWN 1/2` following a successful check. The first sampled `UP` was **1.315 s after** page sampling began. B's own proxy already showed both B workers `UP` and both retained weight 1 throughout its measured page phase. The different ingress histories explained the 27/25 split on this runner. The server-selection and HTTP 2xx counter increments matched the actual numbers of pages at both ingresses. [Slot 1 trace](2026-12-03-ha-page-diagnostics-slot1.json.gz) · [Slot 2 trace](2026-12-03-ha-page-diagnostics-slot2.json.gz) · [HAProxy 3.4 statistics field definitions](https://docs.haproxy.org/3.4/management.html#9.1)

For a deployment check, retain the initial transition requests, then sample both ingresses over the same wall-clock interval covering multiple health checks. Record actual application identity and timestamps, plus each ingress's own status, `check_health`, effective weight, `lbtot` and HTTP response counts. Keep a zero-sample cell visible. If the idle slot stays `UP` with positive weight and selection stays flat after several check intervals, investigate routing and server selection. If the proxy still reports a failed check or partial rise, compare its readiness result with the direct application's result. Both are observations from different paths.

## What happened to the acknowledged writes

These are controlled Patroni switchovers under asynchronous replication. After each switchover the observer waited for the new follower to replay a WAL fence, connected independently to each physical PostgreSQL member, and reconciled the cumulative action journal. For every HTTP-accepted action it checked the exact alert ID, west tenant, acknowledged state, original seed history entry and exactly one additional action with its expected ID, user and text. Every never-targeted alert in the tracked population retained its original customer, status and complete history hash. The four explicitly named east/west controls also have full records in each archive.

| Coherent slot | Switch | Action attempts | HTTP-accepted | Immediate GET confirmed | Present exactly once on both members |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | A→B | 9 | 6 | 5 | 6 |
| 1 | B→A | 11 | 7 | 7 | 7 |
| 2 | A→B | 15 | 7 | 7 | 7 |
| 2 | B→A | 11 | 8 | 8 | 8 |

All **28** accepted actions appeared exactly once on both physical members. All **18** remaining attempted alerts retained their initial state and history. One accepted write received HTTP 200 followed by HTTP 503 on its immediate confirming GET. Its exact history entry was present on both members at the first fence and after the return switchover. The earlier study's unconfirmed write had no equivalent physical evidence. A later successful run cannot establish its individual outcome or guarantee zero data loss during an unplanned asynchronous failure.

## Reproduce the audit

Run `python3 bench/audit_ha_page_diagnostics.py` from this branch to inspect the compressed records, all six healthy page phases, individual proxy counters, state changes and physical action/controls without a database. Add `--original-dir /path/to/original/bench/results` to verify the original per-site HTTP time totals and destination counts against the two earlier archives. The read-only diagnostic added one private mode-0600, user-level Unix socket on each HAProxy and sampled both proxies approximately every 501 ms. It also marked each phase and switch on the same monotonic clock as the page requests. There were 244 and 235 complete two-site snapshots across the two jobs. Half-second observations bracket changes and can miss shorter states. [Exact diagnostic fixture](https://github.com/steliosx/alerta-fastpath/tree/c2692b2da456fb8207eb9e69735cccc8950158bb/bench)
