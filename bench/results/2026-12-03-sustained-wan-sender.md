# Sustained WAN sender load and recovery after a writer stall

Both two-slot senders accumulated a backlog at 166.7 events/s over a nominal 50 ms WAN. After a 1.2-second writer stall, the busy-period p95 landed between **4.22 and 4.55 seconds**. The faster policy changed between the two runners. Dispatching immediately when a slot was free did help at quiet load and in recovery. Its quiet p95 was **58 ms**, and it cleared all outstanding offers **9.49–9.88 seconds after the writer unlocked**, compared with **10.75 seconds** when the sender always formed groups of four or waited 24 ms. All **8,768** generic and urgent writes were reconciled on both PostgreSQL members. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47100607226) · [Companion 36-event burst](https://github.com/steliosx/alerta-fastpath/blob/aabb627ec011a0bd2f20749a661cc38b79886c15/bench/results/2026-12-03-sender-available-slot.md)

## Offered-event latency

The two numbers in each cell are the forward and reverse runners. Each policy received 2,160 generic events on each runner. The quiet periods lasted 10 seconds each, with 12 seconds of busy traffic between them.

| Offer-to-acknowledgment metric | Timed groups of four | Available-slot FIFO |
| --- | ---: | ---: |
| Starting quiet period p95, ms | 81.2 / 81.7 | 57.5 / 58.4 |
| Busy period p95, ms | 4,375.3 / 4,414.3 | 4,220.2 / 4,549.9 |
| Entire return to quiet p95, ms | 4,186.7 / 4,218.5 | 3,893.6 / 4,274.6 |
| Last five seconds p95, ms | 526.5 / 549.3 | 57.6 / 59.2 |
| All generic offers p95, ms | 4,368.7 / 4,407.3 | 4,209.4 / 4,540.2 |
| Worst generic event, ms | 4,571.8 / 4,606.9 | 4,404.5 / 4,748.4 |
| Generic events over 250 ms, of 2,160 | 1,915 / 1,926 | 1,916 / 1,938 |
| Generic POSTs | 660 / 660 | 634 / 632 |

The available-slot sender posted the first quiet arrivals immediately and coalesced pending arrivals whenever both slots had been occupied. The fixed timer added its fill wait to the quiet path. The available-slot sender also coalesced some later quiet arrivals that had queued behind busy traffic. It used 632–634 requests, compared with 660 for the timed policy. The reversal in busy p95 across hosts leaves the busy-latency ranking unresolved.

## What built the queue, and when it cleared

Six seconds into the busy period, **215–239 generic offers were already awaiting replies** when the database lock was acquired. During seconds 12–15, before that lock, both policies acknowledged **128–133.3 events/s** with **99.46–99.96%** of available generic HTTP slot time occupied. Once the writer unlocked, all four arms still acknowledged only 130.7 events/s during seconds 19–22, while the sender continued offering 166.7/s. Waiting for the stall to end restored service. The queue continued growing until the offered rate fell.

| Backlog and time to drain | Timed groups of four | Available-slot FIFO |
| --- | ---: | ---: |
| Peak offered events awaiting a full reply | 593 / 598 | 581 / 612 |
| Peak offers awaiting HTTP dispatch | 585 / 590 | 573 / 604 |
| Events awaiting a reply on writer unlock | 417 / 417 | 411 / 431 |
| Time after unlock to finish pre-unlock offers, ms | 3,221.0 / 3,245.9 | 3,131.0 / 3,302.6 |
| Time after unlock until the sender next had zero outstanding, ms | 10,753.9 / 10,754.2 | 9,488.5 / 9,876.0 |
| Events awaiting a reply at the first resumed quiet offer | 593 / 593 | 579 / 607 |
| Time after return to quiet to finish all busy offers, ms | 4,517.1 / 4,550.0 | 4,392.5 / 4,713.4 |
| Time from last scheduled offer to final acknowledgment, ms | 81.1 / 82.0 | 56.7 / 57.3 |

The writer lock released near 17.20 seconds on all four arms. Clearing events that were already offered at release took 3.13–3.30 seconds. The hundreds of events arriving afterward extended the time until the sender was next completely empty. Even after offers returned to eight per second, some busy events took a further 4.39–4.71 seconds to finish.

For a feed with a 250 ms event deadline, measure the acknowledgment rate while the queue is growing and watch the age of the oldest unacknowledged event. Switching between these two fill policies alone could not meet that deadline here. A larger durable buffer could retain the events during an interruption, but buffering does not recover the missed deadlines. Increasing slots or batch size would require a separate trial against the same writer and urgent workload.

## Urgent traffic and receipt integrity

| Urgent Zabbix POST plus authenticated GET | Timed groups of four | Available-slot FIFO |
| --- | ---: | ---: |
| Readback p95, ms | 123.6 / 116.9 | 114.7 / 116.5 |
| Worst readback, ms | 794.8 / 799.3 | 797.7 / 798.4 |
| Readbacks exceeding 250 ms, of 32 | 1 / 1 | 1 / 1 |
| Readback intervals overlapping the writer lock | 1 / 1 | 1 / 1 |

In each arm the single urgent readback exceeding 250 ms overlapped the writer stall. Its separate sender slot let urgent traffic bypass the generic FIFO. All four arms still waited on the same database table during the controlled stall. These 32-offer urgent samples support the individual readback checks, with limited precision for percentiles.

Across both runners, every one of the **8,640** generic events returned an ID in the correct submission position. All **128** urgent events returned HTTP 201 and passed their authenticated HTTP 200 readbacks. The audit matched all 2,192 rows per arm after the asynchronous standby replayed the primary's WAL fence, including IDs, tenants, resource, severity, duplicate count, receipt ID and a positive history length. Every arm rejected the two opposite-tenant probes with HTTP 404. West's measured key counts matched all 2,586 generic POSTs, and east's matched the 256 urgent POSTs and readbacks. Matching the two members at the replay fence verifies their final state.

## What ran

A remote generic sender offered 80 distinct west-tenant events over 10 seconds at eight per second, 2,000 over 12 seconds at 166.7 per second, then 80 over 10 seconds at eight per second. The schedule remained fixed even when both slots were occupied. A separate sender offered one critical east-tenant Zabbix event each second, wrote it and read back its permanent alert ID through the authenticated API. Every generic HTTP submission occupied one of two slots. Both policies accepted at most four events per POST and made one mutation attempt per submission.

At the 16-second mark, a separate session on the disposable writer acquired an exclusive lock on the alerts table, held it for 1.2 seconds and committed. The trace records both acquisition and return from commit. This exercises a temporary stop in alert-table service while HTTP connections stay open. The remote site used a private TCP relay to emulate a nominal 50 ms RTT. The measured remote-minus-local calibration was 51.13 ms forward and 51.09 ms reverse. The single writer stayed at A. Patroni managed PostgreSQL 16.16 at A and B, which streamed asynchronously, with a third etcd voter. Both site ingresses routed to two instances of the installed application at the writer site.

Two independent standard hosted runners used the same source, wheel, topology and offered schedule. Each runner used one private cluster for its two arms and the reverse runner swapped the order. The driver checked all 124 application files against the installed wheel with SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`, rebuilt from `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`. Each runner had a ten-minute job cap. [Exact driver](https://github.com/steliosx/alerta-fastpath/blob/76d60376f0a90a6736cb182eb95ab01ce440f77d/bench/wan_sender_flush.py) · [Hosted jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47100607226)

Each generic latency starts at the scheduled offer and ends when the sender has read its complete HTTP response. For batches the auditor matches each returned alert ID to its individual event and counts the entire batch as acknowledged at that response time. Percentiles are nearest-rank per offered event. Outstanding includes queued events and events already in HTTP. The dispatch backlog counts events that have yet to start HTTP, including formed batches waiting for a slot. The drain for pre-unlock offers includes all events scheduled at or before the recorded unlock. Later offers continue to arrive. The first time outstanding falls to zero answers the separate question of how long the sender takes to clear everything.

The installed Fastpath pilot ran with synthetic, distinct alerts on a single host per simulated cluster and fresh HTTP connections. Real sender buffers, durable spooling, TLS, reconnects, duplicates, packet loss, failover and remote external plugin latency need separate trials. The two runs support a comparison of these policies on this offered trace. A longer shift and measured capacity at your actual RTT are needed to set production burst allowances and queue limits.

## Reproduce the receipt and backlog audit

From this branch, run the following command with Python 3. It replays sender admission, checks status, tenant, ordered IDs, complete-prefix headers, durable fields, API-key counts and physical digests, and recomputes phase latency and queue depth.

```sh
python3 bench/audit_sustained_sender.py \
  bench/results/2026-12-03-sustained-sender-forward.json.gz \
  bench/results/2026-12-03-sustained-sender-reverse.json.gz
```

The artifacts are the original compressed GitHub outputs. Their SHA-256 digests and sizes are below.

| Archive | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward runner](2026-12-03-sustained-sender-forward.json.gz) | 364,717 | `9f0d3ea3d94380948f6ffaff55087b4b24c26b9c67f5c8d2ec481f8e9814f7cc` |
| [Reverse runner](2026-12-03-sustained-sender-reverse.json.gz) | 365,574 | `017b2670b170ffe3c9dee93d45324a57974c8f06ccf43b14570c99b98210bf0c` |
