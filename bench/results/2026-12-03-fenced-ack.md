# Retrying operator acknowledgements after an asynchronous site loss

A desk can safely reconcile an uncertain ACK on the PostgreSQL timeline that survives a failover by retrying its original idempotency key. This trial also demonstrates the limit of that promise. The former primary returned HTTP 200 and showed the changed alert to a second read. When its WAL had yet to reach the standby, the promoted database showed the alert as open. Reusing the same key applied the action anew on the survivor.

| State before old primary loss | What the promoted site saw | Result of two retries, one from each ingress |
| --- | --- | --- |
| Completed ACK and receipt had replicated | Acknowledged alert, one matching history entry, completed receipt | Both returned the completed outcome. The history still contained one ACK. |
| A row lock held the original action past its deadline. The API returned 503 and the pending receipt replicated | Open alert, zero matching history entries, pending receipt | The first retry completed the action. Both returned 200. The history contained one ACK. |
| The original ACK returned 200 and readback confirmed it after the replication link was cut | Open alert, zero matching history entries, no receipt | The first retry reapplied the original intent on the new timeline. Both returned 200. The survivor contained one ACK. |

Each case ran on two separate disposable clusters, one with native connection pooling and one with PgBouncer. Reusing a surviving key with different action text returned HTTP 409 in both. The separately seeded foreign-customer alert and its history remained unchanged.

## What to do at the desk

1. Persist the original action, alert ID and idempotency key until the outcome is known. After an interrupted response, read the alert and retry the same intent within its documented lifetime.
2. After an unexpected promotion, check the authoritative writer and reconcile the affected action history. An etcd witness helps elect the surviving writer. PostgreSQL replication and the site's recovery-point policy determine which acknowledged transactions are present.
3. Keep the replay route scoped to supported local actions. A lost database transaction cannot retract a Python hook, webhook or other side effect that a remote system already observed. Sites requiring zero acknowledged data loss need a separately qualified synchronous policy and its WAN latency and availability trade-offs.

## How the result was established

The hosted run used application `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`, PostgreSQL 16.16, Patroni 3.2.2, etcd 3.4.30, HAProxy 3.4.7, Gunicorn 27.0.1 and two data sites with a third-site etcd witness. The remote path measured 51.9–52.4 ms. Each arm recorded a 2,280-byte replication gap, fenced the original database and its local DCS member, confirmed PostgreSQL advanced its timeline and checked that B and the witness agreed on the new leader. Both desks then read the surviving state from B before retrying. Time from initiating the fence until both routes had been verified was 23.1 seconds with native pools and 36.3 seconds with PgBouncer. These are single observations that include verification time.

Use the fixture and its locked setup on a disposable host. The scenario explicitly interrupts its private WAL channel and stops processes it started for the trial. Run both pool arms separately. The report records original HTTP outcomes, database state, routing and retries. [Exact fixture](https://github.com/steliosx/alerta-fastpath/blob/2b18412a6f35a86a80fa108a3619078ba3b9749c/bench/replay_ack_failover.py) · [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47043150931) · [Native trace](2026-12-03-fenced-ack-native.json) · [PgBouncer trace](2026-12-03-fenced-ack-pgbouncer.json)
