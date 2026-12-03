# Flush immediately when a sender slot is free

A sender that waited only when both generic HTTP slots were busy gave quiet traffic singleton latency and contained a busy WAN burst. For 36 events arriving 6 ms apart across an emulated 50 ms link, **event p95 was 161–169 ms**, down from 827–834 ms for always-single dispatch. Both runs returned all 36 events within 250 ms. A sender that intentionally filled batches of four did better on this busy WAN workload, at **122–138 ms p95**. The available-slot policy is a useful starting point for senders that travel between quiet, local and congested paths. Keep the short timer as a separate trial for a consistently busy remote feed. [Independent forward and reverse jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47098683091)

## Time from scheduled offer to acknowledgment

Each cell shows the per-event p95 in milliseconds on the forward and reverse runners, respectively. Each runner supplied 36 offers per policy and workload. The 35th sorted latency is the reported p95 in each cell.

| Generic source and schedule | Always send singly | Up to 4 with a 24 ms timer | Free slot now, pending FIFO up to 4 |
| --- | ---: | ---: | ---: |
| Writer-local, quiet at 8/s | 9.8 / 6.5 | 31.4 / 30.6 | 6.5 / 6.6 |
| Writer-local, busy at 167/s | 8.6 / 6.1 | 30.5 / 27.7 | 6.9 / 5.2 |
| Remote, quiet at 8/s | 60.0 / 57.6 | 81.6 / 81.7 | 57.7 / 57.7 |
| Remote, busy at 167/s | 833.6 / 827.0 | 137.6 / 122.1 | 168.5 / 160.9 |

At both quiet sites and at the busy writer-local site, every available-slot offer found a free slot and left as a singleton. Quiet local median was 6.2 / 6.0 ms, compared with 6.2 / 5.9 ms for singleton dispatch. Quiet remote median was 56.9 / 56.8 ms versus 56.8 / 56.6 ms. The timed policy added about 24 ms to the quiet medians because its first item waited for a timer with no other events ready. On the busy local path the timed policy generated nine POSTs per run, compared with 36 for the other two policies. That reduction in request volume came with a higher event p95.

## Why the busy WAN favored timed groups

In both runs, the available-slot policy sent the first two offers immediately. The other 34 arrived while the two slots were occupied. Subsequent releases took eight groups of four and a final pair, making **11 POSTs**. The timed policy filled all nine four-item groups before the 24 ms timer fired. Its first event finished in 80.5 / 77.8 ms, versus 58.3 / 61.1 ms for the available-slot policy. Using the first two reservations for singleton requests left two more POSTs to complete the burst. Later offers spent longer in the queue.

| Busy remote workload, forward / reverse | Singleton | Timed four | Available slot |
| --- | ---: | ---: | ---: |
| POSTs per 36 offers | 36 / 36 | 9 / 9 | 11 / 11 |
| Event median, ms | 449.1 / 443.5 | 102.8 / 92.9 | 118.7 / 115.4 |
| Offers exceeding 250 ms | 26 / 26 | 0 / 0 | 0 / 0 |
| Offers still unacknowledged at the final scheduled arrival | 30 / 30 | 16 / 16 | 18 / 18 |
| Time from final scheduled arrival to all replies, ms | 834.2 / 827.4 | 125.6 / 109.5 | 168.5 / 160.9 |

The extra wait on the available-slot path was observable. Its p95 from actual arrival until reservation was 108.9 / 102.3 ms and its p95 from reservation to starting HTTP was 0.78 / 0.22 ms. The corresponding timed-policy intervals were 18.1 / 18.0 ms for fill and 62.3 / 49.3 ms queued after flush. The largest producer wakeup delay was 1.32 ms across all cells. These component percentiles describe separate distributions.

## Urgent traffic and physical verification

Both independent clusters verified all 432 generic events and 36 urgent Zabbix events per runner. Every generic POST returned an alert ID for each event in submission order and every critical alert was read back through the authenticated API. The two physical PostgreSQL members agreed on every stored ID and checked field after each replay fence, with both foreign-customer probes returning 404. Each cluster accounted for 353 generic POSTs against the west key and 72 Zabbix writes and reads against the east key. Across the two runs all 936 offered writes were acknowledged and reconciled. [Forward evidence](2026-12-03-sender-available-forward.json.gz) · [Reverse evidence](2026-12-03-sender-available-reverse.json.gz)

All three urgent POST-plus-GET intervals in each available-slot busy WAN cell overlapped generic work. Their offer-to-readback times were 113.5, 119.8 and 140.1 ms forward, then 116.6, 123.5 and 137.4 ms reverse. Three urgent observations per cell support the receipt check. A stable estimate of urgent latency tails needs a longer, production-shaped trial.

## The sender under test

The candidate reserves a free generic HTTP slot as soon as there is an offer. A sender with both slots occupied holds subsequent offers in a FIFO. A slot completion wakes the dispatcher, which removes up to four items already present and submits them in one POST. When multiple slots free together it continues draining. It waits on the next offer or an actual request completion. It never starts a batch-fill timer or retries a mutation. The recorded sequence of offers, reservations and completions lets the offline auditor check that an event with a free slot left alone, every occupied-slot batch took the first pending items and no third generic reservation opened. FIFO describes admission to a POST. Concurrent requests need not commit in submission order.

The immediate control submits every offer as a singleton. The timed control submits when four items accumulate or 24 ms have elapsed from the first item. Both execute at most two generic HTTP requests at once and retain their queued work until completion. All policies use the same minimal response for a singleton, ordered IDs and the completed-prefix header for a multi-item POST. There is a separate Zabbix sender slot, and each urgent POST is followed by a full authenticated GET.

Each test cell schedules 36 distinct generic notifications across either 4.375 seconds (125 ms apart) or 210 ms (6 ms apart). Per-event latency runs from that event's scheduled offer to the final byte of its batch's acknowledgment. Waiting behind an occupied slot counts towards the event's latency. In the auditor output, the arrival-to-reservation interval called `fill` represents existing-backlog wait in the available-slot arm. The candidate never intentionally waits for another arrival. The same interval can represent an intentional fill wait for the timed policy. Compare total per-event latency across policies.

Both data sites had PostgreSQL 16.16 under asynchronous Patroni replication, HAProxy and two Gunicorn app instances. A third site supplied an etcd vote. The writer stayed at A. Both site ingresses routed requests to the writer's applications. Each cluster ran on a separate standard hosted Linux runner using delayed private TCP relays. A's app pool allowed one database connection per worker. The job rebuilt the same installed v2 wheel, SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`, from `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c` and checked all 124 installed application files. Each runner executed the 12 combinations of sender site, rate and policy. The second runner reversed the first runner's complete cell order. [Measured fixture](https://github.com/steliosx/alerta-fastpath/blob/ad3f0f18a2a1e18d1beb25522229e4697e02badf/bench/wan_sender_flush.py) · [Earlier timed-batch study](https://github.com/steliosx/alerta-fastpath/blob/4228178c9c342e52f1271e3b704cbee3b6e212a1/bench/results/2026-12-03-wan-sender-flush.md)

These are finite, clean bursts of distinct west-tenant events alongside three east-tenant Zabbix notifications per cell. They do not establish sustained throughput, queue bounds during outages, TLS cost, production sender compatibility or the effect of retries and duplicate deliveries. For deployment, replay your arrival bursts and payload sizes across the actual RTT. Record individual deadlines, final drain, the correspondence between returned IDs and stored events in each batch and the urgent lane's confirmation time.

## Reproduce

The calibrated remote-minus-local delay was 51.35 / 51.65 ms. The following command audits all offered items, reservation ordering, urgent readbacks, per-key counts and physical row digests.

```sh
python3 bench/audit_wan_sender_flush.py \
  bench/results/2026-12-03-sender-available-forward.json.gz \
  bench/results/2026-12-03-sender-available-reverse.json.gz
```

The two saved JSON archives are 35,188 and 35,296 bytes compressed, respectively. Their SHA-256 digests are `ec5ce6048f7782a7a9dac1ed34387007c1c7d93c80849f7f060fc4d75a8c1ba2` and `4ee1edefa470f9432035f4559bf218f2dec87f51dfdeea18481cf3e170a4bf3b`. The exact hosted invocation selected `--policy-set available` on each independent runner. The default harness invocation still selects the previous singleton/short/long study. [Pinned manual workflow](https://github.com/steliosx/alerta-fastpath/blob/ad3f0f18a2a1e18d1beb25522229e4697e02badf/.github/workflows/check.yml)
