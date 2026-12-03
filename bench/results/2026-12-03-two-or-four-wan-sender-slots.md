# Two or four sender slots on a sustained 50 ms WAN

Four generic HTTP slots reduced busy-event p95 from **11.18 to 5.37 seconds** on the forward runner and from **5.21 to 1.20 seconds** on the reverse runner. The sender kept up with the offered 166.7 events/s before the writer stall on only one of the two runners. Even that four-slot arm had 698 of 2,160 generic offers exceed 250 ms over the full trace. Increasing slots also changed urgent Zabbix latency in opposite directions across the two hosts. Use four slots as a locally measured option when generic bursts miss deadlines, with an explicit urgent readback limit. [Hosted trials](https://github.com/steliosx/alerta-fastpath/actions/runs/47102149967)

## Same offered work and batch composition

Each arm sent exactly 660 authenticated generic requests, consisting of 160 single-event POSTs and 500 four-event POSTs. All four arms reconciled 2,160 generic writes and 32 critical Zabbix writes per arm after replay on both physical PostgreSQL members, for **8,768 durable writes** in total. All 128 urgent authenticated readbacks succeeded. Eight opposite-tenant reads across the four arms returned 404. The application worker and database connection budgets stayed fixed.

| Metric, forward / reverse | Two sender slots | Four sender slots |
| --- | ---: | ---: |
| Quiet-start p95, ms | 403.0 / 81.8 | 132.7 / 81.7 |
| Busy-offer p95, ms | 11,184.5 / 5,207.9 | 5,368.2 / 1,200.5 |
| Return-to-quiet p95, ms | 11,159.2 / 5,022.7 | 5,264.1 / 119.2 |
| Worst offered event, ms | 11,570.3 / 5,433.2 | 5,730.5 / 1,404.4 |
| Generic events over 250 ms, of 2,160 | 2,085 / 1,955 | 2,050 / 698 |
| Acknowledged events/s before the stall, seconds 12–15 | 80.0 / 126.7 | 98.7 / 166.7 |
| Sender slot time used in seconds 12–15, % | 100.0 / 100.0 | 100.0 / 77.7 |
| Acknowledged events/s after unlock, seconds 19–22 | 97.3 / 117.3 | 110.7 / 184.0 |
| Outstanding generic offers just before the writer lock | 534 / 249 | 301 / 37 |
| Peak outstanding generic offers | 1,036 / 674 | 681 / 235 |
| Peak offers awaiting HTTP dispatch | 1,028 / 666 | 665 / 219 |
| Elapsed after writer unlock to finish all pre-unlock offers, ms | 8,039.6 / 3,624.4 | 3,620.2 / 969.7 |
| Elapsed after return to quiet to finish all busy offers, ms | 11,546.3 / 5,409.2 | 5,706.5 / 265.6 |
| Time from final scheduled offer to final acknowledgment, ms | 3,963.4 / 82.0 | 81.8 / 82.0 |
| Urgent write plus readback p95, ms | 810.7 / 183.0 | 308.5 / 244.8 |
| Worst urgent write plus readback, ms | 821.0 / 803.0 | 824.6 / 824.8 |
| Worst busy-period urgent readback outside the writer lock, ms | 821.0 / 183.0 | 299.0 / 244.8 |
| Urgent readbacks over 250 ms, of 32 | 5 / 1 | 7 / 1 |

## Capacity, backlog and urgent readbacks

Before the pause, four slots delivered the full 166.7 events/s in the reverse runner's three-second window. Its outstanding count was 37 when the table lock was acquired, compared with 249 for two slots. After unlock it acknowledged 184 events/s during seconds 19–22 as it worked through queued offers. On the forward host four slots delivered 98.7 events/s before the stall and 110.7/s in the corresponding post-unlock interval. Its queue was already 301 events deep at lock acquisition. Both arms used the same fill policy and event distribution.

The two hosts differed substantially, including in the quiet period. Under two slots, quiet-start p95 was 403.0 ms forward and 81.8 ms reverse. The measured remote-minus-local path calibration was 50.71 and 50.95 ms, respectively, and worst producer scheduling jitter across the four arms was 14.15 ms. The captures identify observed receipt and queue timing. They do not localize the host-to-host difference to CPU, relay scheduling, database or application contention.

Four slots cut the peak generic backlog on both hosts. For urgent traffic, the worst readback was 825 ms with four slots on both hosts. Outside the forced database pause, median busy-period urgent readback moved from 134 to 224 ms forward and from 115 to 117 ms reverse, with 11 such observations in each arm. The overall urgent p95 fell on the slower forward host but rose on the reverse host. More generic capacity did improve the generic queue on both runs. These urgent samples do not support a guarantee that the separate urgent lane retains its previous latency. A local comparison should keep the same arrivals, track both deadlines and check behavior during recovery before changing a deployed sender.

## Conditions and verification

The only intentional change was the generic sender's maximum number of simultaneous HTTP requests. Both arms used the same four-event maximum and 24 ms fill timer, a separate single urgent sender, the same payloads, a single attempt per mutation, and new HTTP connections per request. Four concurrent generic HTTP exchanges had to appear in the four-slot trace for that arm to pass. The fixed schedule had 80 quiet offers over 10 seconds, 2,000 busy offers over 12 seconds, and 80 quiet offers over another 10 seconds. A separate tenant sent a critical Zabbix alert every second and immediately read it back by its permanent ID.

Both arms used identical site and server capacity. From B, HAProxy forwarded requests across an emulated 50 ms WAN to the two Gunicorn application instances at A. Each had one worker, two threads and a native pool of one database connection in both arms. PostgreSQL 16.16 ran on each of the two data sites under Patroni with asynchronous replication and a third etcd voter. At 16 seconds, a disposable writer session held an exclusive lock on the alerts table for 1.2 seconds, then committed. A stayed primary throughout. Each independent standard hosted runner executed both policies, with opposite order on the second host and a six-minute job cap. [Two hosted jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47102149967) · [Exact benchmark source](https://github.com/steliosx/alerta-fastpath/blob/4bcdf15ce032c233500e6fc88822a5532014cca5/bench/wan_sender_flush.py)

The installed pilot wheel had SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. The driver checked 124 installed application files against that wheel built from `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`. The raw archives contain monotonic offer, dispatch and complete-response times, returned IDs, both replay-fenced member digests and the reconciled rows. The auditor pairs every ordered generic ID with its expected event, verifies both tenants' access controls, urgent HTTP 201 and 200, completed-prefix headers, per-key deltas, physical fields and observed concurrency. Generic deadline and nearest-rank p95 use scheduled offer to complete response. A single late batch counts as one late observation for every affected event.

Each runner used a single host with private TCP relays and synthetic distinct alerts. The urgent sample included 32 events per arm and one deliberately stalled write. Production RTT variation, deduplication, site overrides, failures requiring client reconciliation and sustained database saturation need independent trials. Four generic slots are a measured option for the given WAN, server and urgency requirements. Other paths can have different limits. [Prior two-slot policy comparison](https://github.com/steliosx/alerta-fastpath/blob/2c3866fe31356d0217c9bf30b74ed39ae67f6923/bench/results/2026-12-03-sustained-wan-sender.md)

## Reproduce

Run this from the benchmark branch to check every receipt and recompute the phase measurements.

```sh
python3 bench/audit_sustained_sender.py \
  bench/results/2026-12-03-sender-four-slots-forward.json.gz \
  bench/results/2026-12-03-sender-four-slots-reverse.json.gz
```

| Original archive | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward runner](2026-12-03-sender-four-slots-forward.json.gz) | 346,983 | `f52bad4cbd3a477f8a8b40f9586c9f650d26fe2b70728478ab9faec0a60b7b3d` |
| [Reverse runner](2026-12-03-sender-four-slots-reverse.json.gz) | 347,575 | `f5d1f371825689eb66bb5a9f78d500bcfdd843ea8508ae5254238b84f1e67a32` |
