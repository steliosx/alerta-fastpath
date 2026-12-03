# Keep the application connection when PgBouncer is already deployed

With transaction PgBouncer already in place, retaining one client connection per Gunicorn worker brought writer-local large-tenant page latency close to the native pool. At the same four-backend PostgreSQL budget, the two runners' medians fell **12.1 → 5.8 ms** and **13.8 → 6.8 ms**. Through the other site’s HAProxy they fell **63.6 → 57.0 ms** and **68.3 → 58.6 ms**. Reusing client connections is worth testing on a site that already operates PgBouncer. A native pool alone remained the simplest measured option for this light workload. [Earlier native/shared-pool comparison](https://github.com/steliosx/alerta-fastpath/blob/45aaa13ffcf6023b23e0a7c4bb3fa036008848bc/bench/results/2026-12-03-ha-pool-key.md)

| How applications connect | Writer-local HTTP, runner 1 / 2 | Remote desk, HTTP to writer site | Remote desk, SQL to writer site | New client connections in six measured phases |
| --- | ---: | ---: | ---: | ---: |
| One native slot per worker → PostgreSQL | 5.5 / 5.5 ms | 56.4 / 57.2 ms | 464.2 / 466.6 ms | 0 |
| New application clients → transaction PgBouncer | 12.1 / 13.8 ms | 63.6 / 68.3 ms | 472.6 / 498.4 ms | 1,932 |
| One retained application slot per worker → transaction PgBouncer | 5.8 / 6.8 ms | 57.0 / 58.6 ms | 466.8 / 477.9 ms | 0 |

The timing cells are medians for the 11,899-alert tenant's coherent full page. Both runners executed all three arms, reversed which app slot held the candidate, and ran the arms in opposite orders. The 101-alert tenant, the ordinary count/list route and individual phases are in the archives. This is a comparison of complete connection configurations. It does not isolate the milliseconds of SCRAM, TLS, a single SQL query or CPU scheduling.

Each paired connection snapshot brackets 208 full page reads. Counters inside all four serving processes counted each successful psycopg2 connection open, including openings by concurrent database-backed readiness checks. Consequently 1,932 opens are **not** 1,932 unique reader requests. The PgBouncer-only configuration served 1,248 verified pages across its six phases. Zero opens in a warmed interval means the workers reused established connections. The connection counters include the 16 first-round pages per phase that the latency table omits. Worker startup, switchover and the preceding readiness and credential checks were outside the brackets.

## Conditions to keep in your own run

- All configurations used the same qualified application source, ordinary API-key accounting, two independent tenant credentials, role-aware HAProxy routing, two Gunicorn instances per site and PostgreSQL 16.16 with asynchronous Patroni replication and a third-site etcd witness. Each trial switched A → B → A. PostgreSQL enforced a four-connection limit for the application role. Each of the two transaction PgBouncer instances allowed two server connections. Application-side pool size was zero or one as indicated.
- The PostgreSQL connection counts sampled immediately before and after measurement ranged from zero to four. Those are snapshots. Database server connections and process-local PostgreSQL client connections measure different resources.
- The six clusters completed 3,744 authenticated full-page checks. Direct and routed envelopes matched per tenant in each phase. Summed key usage matched completed page requests on the primary and on the physical standby after replay. Expired, revoked and insufficient-scope keys returned the expected HTTP responses. Successes still exercised the regular per-request authorization and driver writer checks.
- Demand was two closed-loop clients, one per site. The schema and key setup used the ordinary public schema and synthetic credentials. Before choosing pool sizes for a larger installation, run with simultaneous desks, senders, readiness checks, the site's own Python plugins and production-equivalent connection settings. Include both sequential and bursty phases. Recheck any dependency on session-level database state with the intended transaction pool. The repeated healthy-page measurements do not price real WAN TLS or predict saturation.
- The inherited legacy upper bound lacked a fractional part, so the list resolved it to request time. All fixtures predated both bounds and all 3,744 actual pages were checked against the two intended tenant populations. Use the canonical fractional spelling for historical data. [Cutoff control](https://github.com/steliosx/alerta-fastpath/blob/ef7263716e30058d198bffde1f57526cdc3218d7/bench/results/2026-12-03-timestamp-parse.md)

## Verify the data

Run `python3 bench/audit_ha_pgbouncer_reuse.py` on this branch. It verifies the sampled application and database budgets, role sequence, real key cases, page/query shape and restored cluster routing against the measured source. [Exact harness](https://github.com/steliosx/alerta-fastpath/tree/9d3e650560bc1548f85b4eda67a0b8cdfb086c7f) · [Hosted jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47093003319) · [Auditor](../audit_ha_pgbouncer_reuse.py)

| Runner | Native | Fresh clients to PgBouncer | Retained clients to PgBouncer |
| --- | --- | --- | --- |
| 1 | [Archive](2026-12-03-pgbouncer-client-native-1.json.gz) | [Archive](2026-12-03-pgbouncer-client-pgbouncer-1.json.gz) | [Archive](2026-12-03-pgbouncer-client-layered-1.json.gz) |
| 2 | [Archive](2026-12-03-pgbouncer-client-native-2.json.gz) | [Archive](2026-12-03-pgbouncer-client-pgbouncer-2.json.gz) | [Archive](2026-12-03-pgbouncer-client-layered-2.json.gz) |
