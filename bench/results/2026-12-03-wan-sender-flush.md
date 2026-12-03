# When should a generic alert sender flush its batch?

**Send immediately for a quiet stream or for the tested writer-local sender. Start with a cap of four and a 24 ms timer for a comparable busy sender across a 50 ms WAN.** Across two independently ordered runs, the busy remote desk's event p95 fell from 824–864 ms with singletons to 130–145 ms with four-item batches. A twelve-item cap drained the final backlog earlier and saved six more HTTP requests, though its event p95 rose to 142–151 ms. These settings belong to the sending client. [Hosted run and both standard runners](https://github.com/steliosx/alerta-fastpath/actions/runs/47096747975)

## What changed for an individual offer

Each sender saw 36 distinct generic events on a fixed arrival schedule. An event became eligible only at its offer time. Two generic HTTP slots ran independently of the producer. The first arrival in an empty batch started its timer, and the sender submitted the batch when full or when that timer expired. At stream end the last batch followed the same rule. Three urgent Zabbix events used their own client slot during each cell, and each critical POST was followed by an authenticated GET.

Each cell shows the two runs' range of per-event p95 values in milliseconds. Each run contributed 36 actual generic responses per cell. A was the writer site and B sent through its local HAProxy to the writer-site applications.

| Source and offered traffic | Immediate singleton | Up to 4, 24 ms | Up to 12, 96 ms |
| --- | ---: | ---: | ---: |
| A, quiet at 8/s | 11–80 | 35–36 | 103–105 |
| A, busy at 167/s | 5–10 | 29–34 | 89–99 |
| B, quiet at 8/s | 57–63 | 83–84 | 154–155 |
| B, busy at 167/s | 824–864 | 130–145 | 142–151 |

At 8/s, the 125 ms interarrival gap exceeded both timers. Every policy sent 36 single-item HTTP requests. The quiet writer-local **medians** were 5.5–6.7 ms immediate, 29.6–31.2 ms short timer and 101.5–103.2 ms long timer. Three scattered local singleton HTTP calls took 73–86 ms on the forward runner, which accounts for the large p95 variation in that cell. The quiet remote medians were 56.2–57.7 ms, 80.4–81.7 ms and 152.2–153.9 ms respectively.

At 167/s, both batching policies filled before their timers. The short policy sent nine requests of four, and the long policy sent three requests of twelve. At site A, keeping two immediate HTTP slots available already handled the 210 ms burst with low waiting time. At site B, the two slots spent most of the burst waiting on the WAN. The short batch reduced that queue enough to pay back its fill time.

| Busy site B, per run | Immediate singleton | Up to 4, 24 ms | Up to 12, 96 ms |
| --- | ---: | ---: | ---: |
| p95 fill delay per generic event | <0.1 ms | 18 ms | 66 ms |
| p95 wait for a generic HTTP slot after flush | 767–803 ms | 57–69 ms | <0.4 ms |
| p95 REST duration, weighted by events in each request | 59–64 ms | 63–66 ms | 76–86 ms |
| Generic offers taking over an illustrative 250 ms budget, out of 36 | 26–28 | 0 | 0 |
| Time after the last offered event until all generic replies arrived | 824–864 ms | 118–133 ms | 76–86 ms |

Every event's elapsed time starts at its scheduled offer and ends once its HTTP response has been read. The raw timestamps separate producer wakeup jitter, actual fill wait, time waiting for a free sender slot, and serialization/HTTP/server/response time. The largest observed producer wakeup delay was 1.26 ms. Component percentiles summarize their own distributions.

## Urgent delivery and durable accounting

All 72 urgent POSTs returned the expected east-tenant critical Zabbix alert and all 72 authenticated GETs read the same ID, host, event and provider event ID. End-to-end from urgent offer through GET ranged from 8.7 to 40.8 ms at the writer and 109.8 to 152.0 ms across the WAN. At busy site B, all 18 urgent POST-plus-GET intervals overlapped an in-flight generic request. At quiet site A, the sends fell in gaps between generic HTTP requests. Three urgent observations per cell support the readback check. They provide too little evidence to rank urgent tail latency by policy.

Both standard runners independently rebuilt the installed pilot wheel. Each sent 432 generic events plus 36 urgent events through two data sites and an etcd witness. Every measured request reached an A application instance. Each primary issued a WAL replay fence after every cell. At the fence, all ordered IDs matched tenant, resource, event, severity, service, receipt fields, duplicate counter and stored history on both physical PostgreSQL members. Cross-tenant reads returned 404. The 312 generic POSTs per runner used the west key 312 times, and the 36 urgent POSTs and GETs used the east key 72 times during the measured intervals. All 936 offered writes across both runs were accepted and accounted for. No retries or discarded events were needed.

The native application pool allowed one connection per worker. Each run used two writer-site application workers, a stable primary, PostgreSQL 16.16 and HAProxy 3.4.7. The observed local-versus-remote calibration difference was 50.6 and 51.3 ms. A database-free request through the remote ingress measured 51.9–53.0 ms. The offered events and counts match across policy arms, with distinct resource names to prevent deduplication. The two runs visited the same 12 cells in opposite orders. Single-event generic acknowledgments requested the minimal response, and multi-event responses carried the ordered IDs and the completed-prefix header.

## Applying the result

Choose based on time from the sender's receipt of an event to its acknowledgment. On this topology the four-item policy had the lowest busy WAN event p95. The twelve-item policy had the shortest drain once the burst ended and used three POSTs instead of nine. Compare both if draining an accumulated queue matters more than individual wait. For quiet sources, an immediate flush saved time on both paths. For sustained traffic, variable RTT, jitter, TLS, contention, retries or a real Zabbix/Veeam sender, repeat the trial with deployment-specific arrivals and deadlines. The earlier integration test measured pre-filled arrays, outbound notification delivery and partial-batch handling. Preserve its prefix-reconciliation rules when a delivery fails. [Existing receiver experiment](../essential_receivers.py) · [Receiver and retry behavior](../../docs/integrations.md)

## Reproduce the measurements

The application source was `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`. The exact wheel SHA-256 was `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. All 124 packaged application files matched the installed files. The fixture was `73171c12932218f64561213735f2dc63ce41de76`. [Exact scheduled-sender fixture](https://github.com/steliosx/alerta-fastpath/blob/73171c12932218f64561213735f2dc63ce41de76/bench/wan_sender_flush.py)

| Original compressed job evidence | Bytes | SHA-256 |
| --- | ---: | --- |
| [Forward order](2026-12-03-wan-flush-forward.json.gz) | 32,922 | `ab177208596ba691f729ba81dd25ba5f960663e9b408388a4b4429096357aa10` |
| [Reverse order](2026-12-03-wan-flush-reverse.json.gz) | 33,091 | `1a08ea5811a78da2a0a0f5eafabc4c4a4531941cbc6d328d4a0ca708cf7a1995` |

Run the offline audit with standard Python to recheck response ordering, physical row digests, per-key accounting, fill triggers, dispatch concurrency and per-event percentiles.

```sh
python3 bench/audit_wan_sender_flush.py \
  bench/results/2026-12-03-wan-flush-forward.json.gz \
  bench/results/2026-12-03-wan-flush-reverse.json.gz
```
