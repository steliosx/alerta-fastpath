# What a permanent alert link and latest receipt survive after an asynchronous site loss

Both pools showed the same operator-visible failure. The old primary returned **HTTP 201 for all four notifications accepted during its replication gap**. After the standby took over, neither customer's new alert existed and neither customer's duplicate update had survived. All four notifications accepted before the gap had replicated. The two customers could still open their earlier permanent links, see the earlier payload and resolve the previous latest duplicate receipt. Each result was reproduced in independent native-pool and PgBouncer clusters using the identical installed pilot wheel. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47095923868)

| What an operator follows | On A after isolated sends, before fencing | On promoted B before resend | On B after resending the identical payload |
| --- | --- | --- | --- |
| Replicated alert's permanent ID | 200, duplicate count 2 and the isolated update | 200, count 1 and the last replicated payload | Same permanent ID, 200, count 2 and resent payload |
| Last duplicate receipt replicated before the cut | 404 after the isolated update supersedes it | 200 again, resolving to its original parent | 404 after the resend supersedes it |
| Duplicate receipt issued by A during the gap | 200, points to the replicated alert | 404 | Still 404. The resend has a different receipt ID |
| Permanent ID from an alert first created during the gap | 200, count 0 | 404 | Still 404. Resending creates a different permanent ID at count 0 |
| Any of the other customer's IDs or receipts | 404 | 404 | 404 |

A latest receipt is a time-dependent lookup. A 404 on the promoted site can coexist with a genuine earlier 201, and an older superseded receipt can become valid again. After recovery, reconcile against the surviving writer using the customer's permanent alert ID when available and the original sender event identity and content. If operators decide to resend, capture the returned IDs alongside the earlier ones. For an alert first created during the gap, update the ticket or downstream link to the new ID returned by B. The resend in this experiment was deliberate and used the exact original business payload. It made a new receive on the surviving timeline.

## Two independent physical histories

Each run started with 1,000 synthetic alerts, one new alert per customer and one duplicate each. Reads on A and standby B found the same full-row hashes. While isolated, A applied another duplicate and created one new alert per customer, while direct SQL on B continued to show the replicated baseline. On B after election, the baseline row hashes still matched exactly. The surviving database returned the same complete JSON as before the partition for the full pages and each of the original four identifiers, through both desk endpoints and both application flag configurations.

| Evidence | Native pooling | Transaction PgBouncer |
| --- | ---: | ---: |
| Confirmed generic notifications across baseline, partition and recovery | 4 + 4 + 4 | 4 + 4 + 4 |
| Unreplicated notifications previously acknowledged by A | 4 | 4 |
| Measured WAL gap just before fencing | 18,840 bytes | 18,944 bytes |
| Time from initiating WAL cut to initiating fencing | 1.31 s | 1.94 s |
| B confirmed writable on the new timeline after fencing began | 23.00 s | 19.06 s |
| Complete authenticated reads verified | 288 | 288 |

Each run verified 32 full pages, 80 visible detail responses and 176 expected 404s. For the same request, the complete response body matched with the pilot flags enabled and disabled. The new primary advanced from timeline 1 to 2. Observers on B and the witness each agreed that B owned the leader lease. The two runs each induced a single failure, so their promotion times are individual observations. [Native evidence](2026-12-03-async-receipt-loss-native.json.gz) · [Transaction PgBouncer evidence](2026-12-03-async-receipt-loss-pgbouncer.json.gz)

## What the trial isolates

Each run started two data-bearing sites and a third etcd voter on one disposable Linux host. Each data site had a PostgreSQL server managed by Patroni, two installed Gunicorn app instances and HAProxy. The private delayed relays emulated 50 ms of cross-site round-trip time. One run used native PostgreSQL pooling and another used transaction-mode PgBouncer. Both installed the qualified wheel built from `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`, SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. The app workers checked its distribution hash and imported modules from the installation location. Both optional receipt-detail indexes were present. [Pilot wheel and installation](https://github.com/steliosx/alerta-fastpath/blob/735fa3a4765604d535e389cfab0b7fb0d5996ca2/docs/desk-pilot-v2.md)

1. Send a generic notification and a duplicate for each of two authenticated customers. Wait for a replay fence, then compare complete stored row fingerprints directly on primary A and standby B. The receipt for the duplicate is distinct from the permanent parent ID.
2. Cut the private A-to-B WAL stream and require disappearance of the sender and streaming receiver. While A still owns the writer lease, send one duplicate for each earlier alert and create a completely new alert for each customer. Reconcile the four HTTP 201s with A's physical rows and verify that B still has its earlier state.
3. Stop only A's private Patroni and etcd processes and abruptly shut down its pinned PostgreSQL postmaster. The fixture requires the owner, executable, PID file, port, data directory and live SQL identity to agree. Verify A's three listeners have closed while B is still in recovery. Observe B and witness C agree on the new lease, and confirm B has advanced to a new writable timeline.
4. Compare B's rows and both customers' public reads with the pre-partition evidence. Resend the exact message content for the lost duplicate and the lost creation. Record the new server-issued ID(s), duplicate count, resource and text separately for each customer.

Every phase exercised both HAProxy desk endpoints and the writer site's two app instances. The first app enabled both pilot flags, the second disabled both. The installs checked successful full responses against physical parent ID, receipt ID, customer, text, resource and duplicate count. Cross-tenant and missing aliases had to return a scoped 404. The complete JSON for each identical authenticated request had to agree at all four destinations. Full list pages checked order, exact counts and isolation against independent SQL. Per-request database logging distinguished the optional sparse lookup, ordinary lookup, one-statement first page and split first page while preserving the actual product methods. All payloads and identifiers in the archives are synthetic.

The WAL transport cut was deliberate and held through promotion. A's application and ingress could still serve during the partition. The losing PostgreSQL and its local control plane were fenced before automatic promotion. The simulated A ingress continued forwarding to B afterward. This reproduces one acknowledged-write loss and recovery case. Production failure frequency, a complete data center outage and external fencing need separate evidence. The byte gap includes other WAL such as API-key accounting. It cannot be converted into a lost-alert count. [Original private fault-injection fixture](https://github.com/steliosx/alerta-fastpath/blob/7c7f35579329dc5450ec13575938b3760cbde859/bench/ha_site_loss.py) · [Planned switchovers on the same pilot](https://github.com/steliosx/alerta-fastpath/blob/614a055992e884d433a0d60d3a442117f3b6bdd8/bench/results/2026-12-03-installed-v2-promotion.md)

## Reproduce

Run the offline auditor from this branch with Python's standard library. It reconciles the 12 confirmed receives per fixture with both private database states, the WAL positions, fencing and election order. It checks each recorded HTTP status, scoped identifier, route, SQL path and complete-response hash.

```sh
python3 bench/audit_installed_pilot_receipt_loss.py bench/results/2026-12-03-async-receipt-loss-{native,pgbouncer}.json.gz
```

The hosted job ran PostgreSQL 16.16, C collation and UTF-8. It verified all 124 installed application files. The two private clusters ran serially on the same Ubuntu machine. Patroni used a 20-second lease and a maximum permitted failover lag of 1 MiB. PostgreSQL reported no configured synchronous standby. The complete WAL gap in each run was within that admission limit. The measured cross-site RTT penalty was 50.3 and 50.4 ms. The clusters did not receive more data from the fenced writer or undergo failback. The checked workflow pins the product source, lockfiles, wheel hash and HAProxy archive. Reproduce the physical trial on a disposable Linux runner using the manual workflow at the measured harness revision. [Harness and workflow](https://github.com/steliosx/alerta-fastpath/tree/a33500f70bbc03efc0364a55f64e1dae716331ba) · [Offline auditor](../audit_installed_pilot_receipt_loss.py)
