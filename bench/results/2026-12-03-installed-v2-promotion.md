# The installed v2 desk pilot through two PostgreSQL promotions

The qualified wheel preserved full pages, tenant isolation and latest-receipt lookups as the writer moved A → B → A. Native pooling and transaction PgBouncer each passed the same 564 authenticated reads. Across both clusters that was 168 full lists and 960 detail requests. Both new features were enabled in one application instance at each site and disabled in the other. Each access path returned the same complete JSON for the same authenticated request, including expected 404s. [Pilot installation](https://github.com/steliosx/alerta-fastpath/blob/735fa3a4765604d535e389cfab0b7fb0d5996ca2/docs/desk-pilot-v2.md) · [Hosted jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47093712295)

| Verified reads per cluster | Requests | What was checked |
| --- | ---: | --- |
| Full first page | 84 | Ten ordered IDs and texts, customer identity and both distributions matched independent SQL. Both desk ingress routes and all four app instances served the pages. |
| Canonical alert | 84 | The permanent parent ID resolved through the ordinary primary-key path and returned the current receipt. |
| Latest duplicate receipt | 84 | A new receipt resolved to the correct parent, customer, payload and exact duplicate count on each writer. |
| Other customer's current receipt | 84 | Every detailed lookup returned 404 and echoed the same request ID. |
| Superseded duplicate receipt | 228 | Every old alias returned 404 following later writes. The original parent remained accessible. |

The workload seeded 3,000 alerts and sent seven generic notifications per customer. The first created one parent per customer; six later sends updated it. The new primary independently confirmed the previous writer’s exact receipt and count before the next send. Both physical database members agreed on each customer, parent, latest receipt, duplicate count and last payload after replay. The middle phase removed the changed-receipt index on B, checked complete responses through the fallback, rebuilt the index and rechecked those same responses. The final promotion served the rebuilt sparse path on A. The monitor observed SQL in the installed database logger without replacing the gated lookup methods.

## What to expect during a planned switchover

Both desk sites confirmed a new ACK on the promoted writer after 2.40–3.22 seconds with native pooling and 4.29–7.17 seconds with this PgBouncer configuration. These are observations from two switches per configuration. Each arm used a separate runner, so this is insufficient to rank their failover times.

One PgBouncer cutover action returned HTTP 200 for the PUT and HTTP 500 on the immediate confirming GET. It remains unconfirmed in this run; the fixture reconciled the two sender receipt ledgers and did not retain physical action histories for every cutover probe. The other 27 of 28 accepted PUTs had a successful readback. The action endpoint returns `{"status":"ok"}` on success. If readback is uncertain, open the permanent alert ID on the current writer using the same customer scope. Check its state and history for the action, actor, time and submitted text before deciding whether to retry. Planned switchover with a healthy standby does not measure the loss window of abrupt asynchronous failover. [Separate per-action physical reconciliation](https://github.com/steliosx/alerta-fastpath/blob/e26cb3f26b51902be36fa8bb02919be40587fb38/bench/results/2026-12-03-ha-page-diagnostics.md)

Four other cutover PUTs returned 404. The west desk key targeted east-owned fixture alerts 10, 405 and 805 with native pooling, and 1205 with PgBouncer. These were expected tenant denials. Time to the first confirmed ACK therefore includes time spent probing an ineligible alert on the affected desk.

## Reproduction and limits

Both runners rebuilt source `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` into wheel SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. Each checked all 124 installed files under `alerta/` against the wheel. Workers further checked the installed distribution hash and module location. The lab used PostgreSQL 16.16 with UTF-8 encoding and C collation, asynchronous physical replication, Patroni, three etcd voters, HAProxy 3.4.7, two Gunicorn instances per data site and approximately 52 ms calibrated cross-site RTT. Each complete cluster ran on one hosted machine with loopback network emulation. The credential controls used synthetic customer keys.

Run `python3 bench/audit_installed_pilot_promotion.py` to verify all routes, status codes, hashes, SQL shapes and receipt lifetimes against the retained archives. [Harness and workflow](https://github.com/steliosx/alerta-fastpath/tree/93d3b02891d209762a48f6b9509606265a124152) · [Native evidence](2026-12-03-installed-v2-ha-native.json.gz) · [PgBouncer evidence](2026-12-03-installed-v2-ha-pgbouncer.json.gz) · [Auditor](../audit_installed_pilot_promotion.py)
