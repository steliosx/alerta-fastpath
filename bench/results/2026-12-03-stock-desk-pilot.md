# Tuned upstream Alerta and Fastpath on the same mixed desk workload

At 96 offered operations/s on 100,000 alerts, indexed upstream Alerta admitted **80.4%** with direct PostgreSQL and **71.9%** with transaction-mode PgBouncer. The matched Fastpath configurations admitted **100%** and **99.7%**, respectively. At 160/s, Fastpath with eight reusable native connections admitted **99.96%** and completed an ACK plus readback in **17.32 ms p95**. The two-process, four-threads-per-process configuration and every database index were identical across those public-API comparisons. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47068295881) · [100k raw evidence](2026-12-03-stock-desk-pilot-full.json.gz) · [1k smoke evidence](2026-12-03-stock-desk-pilot-smoke.json.gz)

## End-to-end results

Each offered operation has one of eight lanes. Two read the ten latest full alerts for east and west, one reads east alert detail, one issues an ACK and reads back the committed result, and four send ordinary duplicate alerts. Each lane has one outstanding operation, skips an expired slot, and records each completion against its original due time. An ACK plus readback uses two HTTP requests. P95 below pools the two repetitions’ completed operations for the named lane. Missed slots are reported separately. Under saturation the p95 excludes work that never started.

| Full public API, matched four-index layout | Admitted of 5,760 offers at 96/s | East page p95 | ACK + readback p95 | Admitted of 9,600 offers at 160/s | East page p95 | ACK + readback p95 |
|---|---:|---:|---:|---:|---:|---:|
| Upstream, direct | 4,631 (80.40%) | 194.19 ms | 410.59 ms | 5,127 (53.41%) | 188.95 ms | 448.46 ms |
| Upstream, transaction PgBouncer | 4,140 (71.88%) | 227.90 ms | 422.00 ms | 4,197 (43.72%) | 196.70 ms | 386.98 ms |
| Fastpath, direct | 5,760 (100%) | 44.47 ms | 46.30 ms | 7,976 (83.08%) | 141.18 ms | 162.49 ms |
| Fastpath, transaction PgBouncer | 5,740 (99.65%) | 76.56 ms | 155.62 ms | 6,327 (65.91%) | 146.93 ms | 232.59 ms |
| Fastpath, native (four slots per worker) | 5,760 (100%) | 22.85 ms | 13.51 ms | 9,596 (99.96%) | 26.75 ms | 17.32 ms |
| Fastpath, native and paired counts | 5,760 (100%) | 19.22 ms | 13.50 ms | 9,600 (100%) | 23.96 ms | 16.75 ms |

The west customer owned 25,000 alerts, east 50,000. At 160/s their full-page p95s on the native pool were 18.52 and 26.75 ms; with paired counts they were 17.09 and 23.96 ms. This run isolates the paired-count setting by comparing those last two rows. Both groups returned exact severity and status distributions. At the lighter 1,000-row, 32/s three-second smoke, all eight profiles admitted every offer. Smoke validates the routes and identities; it is too short for capacity planning.

**What saturation hid.** At 160/s every list, detail and ACK lane had 1,200 offers across both repetitions and the four sender lanes had 4,800. Indexed upstream direct admitted 511 east lists, 640 west lists, 245 details, 168 ACK/readbacks and 3,563 duplicate receipts. Through PgBouncer those figures were 490, 566, 314, 196 and 2,631. The lower PgBouncer ACK p95 in this cell coexisted with more accepted ACKs, fewer senders and lower overall admissions. Fastpath native admitted 1,199, 1,200, 1,200, 1,199 and 4,798. Service times, offer-to-result times and slot IDs are retained for each admitted operation. The fixture skips a lane’s missed deadline instead of building an unbounded client queue.

## Connections, CPU and write load

PgBouncer used transaction pooling with an eight-server cap. Both upstream and Fastpath external-pool profiles opened a fresh psycopg2 client connection per HTTP request and closed it at Flask teardown. PgBouncer reuses the server connection behind this exchange. Fastpath native reused persistent per-worker client connections directly to PostgreSQL. Total application capacity was eight threads in every profile. Per-request HTTP connections were new even with a native database pool.

| Matched indexed arm, 160 offered/s | New PostgreSQL sessions in the two phases¹ | Combined WSGI CPU seconds per 30s phase² | Whole-cluster WAL per phase² | Accepted ACKs / duplicate receipts, both phases |
|---|---:|---:|---:|---:|
| Upstream direct | 2,653 / 2,656 | 38.13 | 5.66 MB | 168 / 3,563 |
| Upstream PgBouncer | 10 / 10 | 29.36 | 5.33 MB | 196 / 2,631 |
| Fastpath direct | 4,287 / 4,284 | 51.38 | 10.84 MB | 581 / 4,573 |
| Fastpath PgBouncer | 11 / 10 | 33.75 | 7.91 MB | 380 / 3,363 |
| Fastpath native | 8 / 10 | 20.99 | 16.88 MB | 1,199 / 4,798 |
| Fastpath native and paired counts | 7 / 8 | 20.87 | 16.88 MB | 1,200 / 4,800 |

¹ Database session deltas include measurement commands. A separate observer sampled `pg_stat_activity` every 150 ms; the highest client-backend count seen for the 160/s arms was eight. The database session counters do not count PgBouncer client handshakes. Those per-request handshakes follow from the installed application’s lifecycle and pool configuration. We did not instrument their individual durations.

² Means of two 30-second phases. CPU covers the two Gunicorn workers and excludes the database, PgBouncer, monitor and load driver. At 96/s, Fastpath direct and native both served every offer with the same full API. Their per-phase WSGI CPU was 32.54 versus 12.11 seconds; WAL was 10.90 versus 11.02 decimal MB. At 160/s the realized mix and amount of work changed considerably across profiles. Whole-phase WAL alone does not rank write efficiency. The 160/s full-API profiles ended near 97–99 MiB combined worker proportional set size. Database memory and end-to-end system CPU were not measured by that figure.

## Upstream-only choices

1. **Benchmark the index layout on a database copy with the real queue filters.** Within upstream alone, adding the four-index bundle raised admission from 61.89% to 80.40% at 96/s and 39.93% to 53.41% at 160/s. The bundle comprised `alerts(id text_pattern_ops)`, `alerts(customer,last_receive_time DESC,id DESC)`, `alerts(customer,status,severity) INCLUDE(last_receive_time)` and `alerts(last_receive_time DESC,id)`. This comparison identifies the effect of the bundle; it cannot assign each index a share of the improvement or establish its marginal write cost. An open-only queue on largely closed alerts may benefit from a much smaller index. [Official upstream PyPI wheel trial at 0.235% and 25.10% open](https://github.com/steliosx/alerta-fastpath/blob/d859c0fc6bd914abfbcb6c4c9cb6d6382892ac13/bench/results/2026-12-03-upstream-open-customer.md)
2. **Treat backend connection count and client latency as separate goals.** At 96/s, upstream PgBouncer cut new PostgreSQL sessions from 2,415/2,418 to 11/11 across the repeats, while total admissions fell. This matters if scarce server slots, a failover architecture or many application instances require PgBouncer. Benchmark direct and transaction-pooled routes with the same authentication, TLS, plugins, worker count and client-connection lifetime used at your site. Recheck after a failover under your own topology.
3. **Track the operator alongside the senders.** Record offered, skipped and confirmed tasks separately per type. Also collect exact queue membership and counts, confirmed ACK history, repeated-receipt identity, worker CPU, WAL and client/server connections. A single requests/s number weights the busiest surviving lane. Choose budgets against a shift's ACK and queue deadlines and the incident sender burst.

## The slim queue serves a different response

In a separate profile only the two queue lanes switched to Fastpath `/alerts/queue?page-size=10`. They still had to return the exact authorized ten IDs in order. This endpoint returns compact queue fields and cursor information and omits the complete alert objects and live global distributions required of the full public list. At 160/s this profile completed all 9,600 offers; east and west queue p95s were 3.90 and 3.64 ms. The same native pool with the full list and standard counts yielded 26.75 and 18.52 ms. Use the compact result when the desk supports that API contract. The value cannot be attributed to speeding up the unmodified upstream response.

## Provenance, correctness and limits

The [exact harness](https://github.com/steliosx/alerta-fastpath/tree/e86670361f97fb53d0b9a362a67fa0088ae197fc/bench/stock_shift) built separate installed wheels from the Alerta 9.1.0 source import `ed6795f5515b4aee264535214e05400fa332f0e1` and integrated Fastpath `51730b84031ffa70b50823f72899da8632665638`. The stock import originates at upstream `f4312727` and includes synthetic OAuth test fixtures. Its locally built wheel SHA-256 is `0b861204aa7d39d1db2d2f12397c3fbf52bb07e76b5b6596c767126a31eed2d6`; the integrated wheel is `7425846a9bef555cf506d7b53f5d853ac88c317a323ce2ef346d67d87c7dabe1`. Both used identical locked third-party versions, validated by pip. Both applications and the seed harness carry the same base schema Git blob `5b0a3e9a8628ff62ee60824f6527efbfd2f72c45`. Both factories checked the same active built-in plugin chain (remote_ip, reject, heartbeat, blackout and forwarder). The fixture configured no remote forwarding destinations.

Every phase had a fresh clone, a vacuum/analyze and checkpoint, identical synthetic scoped keys, four newly warmed sender parents, and an authenticated foreign-tenant 404. Full list responses checked all ten IDs, tenant, exact total, severity/status distributions, pagination and more flag. Detail checked ID and customer. An ACK required successful mutation, independently read-back ID/customer/status and one matching durable history item. Every duplicate checked parent identity, receive ID, customer, repeat flag and incremented duplicate count. Direct SQL reconciled the final sender parents, last receive IDs, counts and ACK histories. These are semantic checks, not a hash comparison of every field on every HTTP response.

The 100k panel reconciled **97,372 completed of 122,880 offered operations**, including **9,164 ACK histories** and **54,357 duplicate receipts**. The 1k smoke reconciled all 768 offers, 96 ACKs and 384 duplicate receipts. The two gzip files were recovered from the hosted job and verified byte-for-byte against the original log chunks. Run the [offline auditor](../stock_shift/audit_pilot.py) with either or both files; it verifies SHA-256, source IDs, all 40 treatment/order records, admissions, raw timestamp percentiles and the reported reconciled totals.

The standard x64 runner had four CPU affinities and PostgreSQL 16.16, 32 MB shared buffers and local Unix sockets. Two repetitions traversed both the profile and offered-rate order in reverse. Each measured window lasted 30 seconds with one possible final operation draining. Data were synthetic, predominantly shallow and recent. A real shift may have very different scopes, deep plugin history, WAN delays, traffic bursts, shared hardware and failover. This is a short single-primary capacity comparison. The pilot did not measure cold recovery, replication durability, queueing beyond its deadline, percentile confidence intervals, or multihour stability.
