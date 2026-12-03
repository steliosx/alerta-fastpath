# Can PostgreSQL 19 serve the next desk read from the other site?

Keep operator authorization, action confirmation and reconciliation on the current writer. PostgreSQL 19’s native replay wait offers a cheaper way to wait for a known commit on the same branch. Three tests on actual physical replicas showed why a bare WAL position is insufficient to move a desk read.

## Acknowledgement and replay

An authenticated east operator acknowledged an alert on A. The HTTP API on A returned the acknowledged state. The west credential could not read that alert. With B’s WAL replay paused, the wait for durable standby flush succeeded, its 100 ms **replay** wait timed out in 100.39 ms, and the row on B was still open. After replay resumed, the wait succeeded. Within one read-only transaction pinned to B, the exact ID and customer lookup returned the ACK for east and no rows for west.

Twelve trials per cell compared an individual PostgreSQL 19 wait with client rechecks every 20 ms on the same PG19 server. Each recorded exact visibility of a committed alert. At each delay the script alternated method order. The pause was injected on private sockets and the timer excludes the final data query.

| Controlled replay pause | Native median | Client median | Native / client median position commands |
| --- | ---: | ---: | ---: |
| Already replayed | 0.12 ms | 0.23 ms | 1 / 1 |
| 35 ms | 37.51 ms | 40.75 ms | 1 / 3 |
| 95 ms | 98.04 ms | 101.45 ms | 1 / 6 |

## Three failures a successful wait cannot detect

| Trial | Evidence on the physical replica | Application implication |
| --- | --- | --- |
| Position sampled before commit | A separate commit pushed WAL past a pending insert. The standby returned success, the marker remained invisible, and the original transaction rolled back. | Capture the position on the authoritative writer after the relevant transaction commits. Reconcile an uncertain commit first. |
| Later credential revocation | The authoritative application rejected the formerly valid key with HTTP 401. A replica paused after the older ACK fence still had the key row and returned success for that fence. The row disappeared after catch-up. | A prior write fence says nothing about later revocation, tenant transfer or deletion. Use current authorization and scoped identity checks. |
| Unreplicated receipt, followed by promotion | B was disconnected before A acknowledged a new alert. A was then stopped and B promoted. Its timeline forked **before** A’s receipt. A fresh physical standby of B reached a numerically later LSN and returned success for the old receipt’s LSN. Only the new writer’s control alert existed on the new branch. Both branches had the same PostgreSQL system identifier. | Bind consistency tokens to a trusted writer generation and exact effect. On lost lineage or an unknown result, return to the current writer and its receipt/recovery procedure. |

The lab also checked that standby-replay mode on a promoted primary returns `not in recovery`. A real router must handle promotion, cancellation, connection loss and bounded timeout, run the wait before a snapshot-taking query, and keep the subsequent read on the same backend. These measurements apply to private sockets with controlled delay. They do not include WAN round trips, proxy queueing or the cost of serving a production replica. The production routing configuration is unchanged. [PostgreSQL 19 WAIT reference](https://www.postgresql.org/docs/19/sql-wait.html) · [Fastpath evidence after fenced site loss](2026-12-03-fenced-ack.md)

A second physical run checked the reseeded member using the PostgreSQL replication protocol. Both original members reported the same system identity and timeline 1. The promoted member and reseeded standby reported the same identity and timeline 2, and the standby was in recovery. It returned success for the old timeline’s numeric position even though the original acknowledged alert was absent. [Independent rerun](https://github.com/steliosx/alerta-fastpath/actions/runs/47052211262) · [Member identity and alert readbacks](2026-12-03-pg19-member-identity.json)

## Reproduce

The run used a built Fastpath wheel from application source `ee0a36cfec03187bd0c9863d9de663c9b92561b7` and PostgreSQL 19.0. Inspect the single-use manual workflow at the measured driver revision, install the locked Python dependencies and PostgreSQL 19 tools, and run the command as an unprivileged user. The helper provisions and removes private socket-only databases. Application readbacks use Flask’s authenticated test client. The benchmark reads physical SQL state directly as its independent oracle. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47048492659) · [Exact driver and workflow](https://github.com/steliosx/alerta-fastpath/tree/989c532134eca299c74fca0a780985ba504f0729) · [Raw observations and all 72 timing samples](2026-12-03-pg19-standby-wait.json)

```sh
FASTPATH_PG_BINDIR=/usr/lib/postgresql/19/bin \
  .venv/bin/python -I bench/standby_visibility.py --disposable-local
```
