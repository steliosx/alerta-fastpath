# Eight senders updating one alert

At a fixed budget of eight application database connections, four Gunicorn workers with two threads each delivered **717 verified generic duplicates/s** and **527 verified Zabbix duplicates/s** to a single alert. One worker with eight threads delivered 391 and 264/s. On four workers, switching the same clients to eight distinct alerts raised their rates to 891 and 611/s. The shared parent cost 19.6% and 13.7% respectively against those independent-parent rates. The lock preserves the order of the stored alert transitions and operator acknowledgement. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47064818392).

For a service desk receiving a burst against one existing alert, four workers are worth testing within the same connection budget. Size the receiver using the most active individual alert as well as aggregate load. Distinct upstream events should retain their real identities. Changing identities solely to improve a throughput number would change what the operator acknowledges. The two Zabbix rounds show noticeable runner variation. Use this workload to measure capacity on your own hardware.

## Throughput, sender tails and desk confirmation

Rates divide verified duplicates by the sum of measured round wall times including drain. Sender latencies pool individual successful calls across both rounds. The last column lists the two individual operator PUT-plus-GET times. There were only two operator actions in each cell, too few for an operator percentile.

| Receiver | Workers × threads | Parents | Verified/s | Per round, verified/s | Sender p50 / p95 / p99 (ms) | ACK + readback (ms) |
|---|---|---:|---:|---|---|---|
| Veeam map | 1 × 8 | 1 | 391.4 | 391, 392 | 20.4 / 27.8 / 32.5 | 97.7, 88.6 |
| Veeam map | 1 × 8 | 8 | 398.7 | 398, 400 | 19.8 / 26.0 / 29.6 | 50.9, 49.6 |
| Veeam map | 4 × 2 | 1 | 716.8 | 717, 716 | 10.4 / 18.8 / 23.0 | 39.9, 33.9 |
| Veeam map | 4 × 2 | 8 | 891.4 | 891, 892 | 8.4 / 15.0 / 18.3 | 17.1, 23.6 |
| Zabbix | 1 × 8 | 1 | 264.2 | 284, 244 | 23.8 / 78.3 / 151.3 | 119.3, 121.4 |
| Zabbix | 1 × 8 | 8 | 296.0 | 305, 287 | 22.2 / 49.4 / 147.2 | 64.6, 264.0 |
| Zabbix | 4 × 2 | 1 | 527.2 | 515, 539 | 12.1 / 30.0 / 80.0 | 58.8, 55.2 |
| Zabbix | 4 × 2 | 8 | 610.9 | 635, 586 | 9.7 / 24.9 / 86.7 | 23.1, 32.4 |

All 16 measured arms passed. All 95,981 generic and 67,991 Zabbix duplicates returned HTTP 201 with distinct receipt IDs within each arm. For each parent the counts returned by PostgreSQL covered every accepted duplicate, and the stored final receipt and payload matched the highest count. Earlier per-delivery payloads were checked in their HTTP responses. Fastpath retains the latest payload on the parent. Every one of the 42,887 duplicates submitted to the acknowledged parent after the ACK response retained status `ack` and exactly one matching history entry. All 16 recoveries and subsequent normal duplicates closed the intended parent and preserved its history. All foreign controls held. There were 474 out-of-order HTTP completions among overlapping calls to the shared parent. Every pair of nonoverlapping calls remained in count order. An integration that needs stored order should use the per-parent count within each active duplicate sequence. Severity recovery resets it to zero.

## Where time went

| Receiver | Layout | Parents | Ticks with a lock wait | Peak waiting backends | Other alert SQL ms / receipt | Worker CPU ms / receipt | WAL bytes / receipt |
|---|---|---:|---:|---:|---:|---:|---:|
| Veeam map | 1 × 8 | 1 | 99.12% | 5 | 8.583 | 3.003 | 610 |
| Veeam map | 1 × 8 | 8 | 0.00% | 0 | 0.022 | 2.982 | 517 |
| Veeam map | 4 × 2 | 1 | 96.88% | 6 | 3.637 | 2.651 | 585 |
| Veeam map | 4 × 2 | 8 | 0.00% | 0 | 0.025 | 2.603 | 505 |
| Zabbix | 1 × 8 | 1 | 99.63% | 6 | 15.484 | 3.410 | 696 |
| Zabbix | 1 × 8 | 8 | 0.00% | 0 | 0.020 | 3.408 | 566 |
| Zabbix | 4 × 2 | 1 | 96.75% | 5 | 4.844 | 3.016 | 638 |
| Zabbix | 4 × 2 | 8 | 0.00% | 0 | 0.022 | 2.967 | 560 |

During the shared-parent bursts, almost every sampled blocked backend was executing the alert-selection `SELECT … FOR UPDATE`. The observed lock wait types were `tuple` and `transactionid`. With eight independent parents, the sampler observed zero locks in either layout on either route. The broader “other alert SQL” statement group includes the matching query and other alert reads. Its accumulated execution time per receipt rose from 0.020–0.025 ms with independent parents to 3.637–15.484 ms with a shared parent. A sample can miss shorter waits. Multiple backends execute concurrently, so statement milliseconds cannot be added to foreground latency. The Zabbix four-worker p99 was 80.0 ms on one parent and 86.7 ms on eight, despite the shared-parent p95 being higher. Preserve that variation when comparing tails.

Both jobs ran PostgreSQL 16.16 (Ubuntu 16.16-1.pgdg24.04+1), with four CPUs visible in process affinity and no finite quota visible in the sampled cgroup controls. Each independently built Fastpath wheel had SHA-256 `d9dc1b9241d005f9be699f6d127f27a1d26fb2117426369e00ae876a49fe957f`. The standard seed includes an ID-pattern B-tree and the target alerts are separate additions.

| Full raw evidence | Gzip bytes | SHA-256 |
|---|---:|---|
| [Veeam map](2026-12-03-receiver-contention-generic.json.gz) | 3,588,854 | `ac47383feacce54a71e0af7b3cb1fd2e62e9260ac455edd4a7579a76042320c1` |
| [Zabbix](2026-12-03-receiver-contention-zabbix.json.gz) | 2,546,736 | `cb9c5889939e1bda97448993453846de841241cd10e30295687d8e79ac5c9879` |

## What was measured

Each receiver ran in its own public Ubuntu 24.04 job. Within a job, eight closed-loop clients each had a distinct key scoped to the same customer and a single outstanding request. Each HTTP call opened a fresh loopback connection. A 20-second arm targeted either one existing alert or one alert per client. The worker configurations both had eight Gunicorn threads and eight native PostgreSQL slots. Each arm started from a new copy of the same 100,000-row synthetic database, with an additional same-resource alert in a foreign tenant. After the first four arms, the sequence ran in reverse on the same runner. Cross-route timing differences include different runner hosts.

The generic receiver used the configured Veeam profile. Each backup message included an individual client/sequence marker and a mapped error or recovery state. The Zabbix receiver used one trigger per host, one distinct provider event ID and an individual alert text per delivery. HTTP, authentication, the installed wheel, PostgreSQL and all five configured built-in hooks were real. The payloads were synthetic. There was no Zabbix or Veeam server, custom deployment plugin, outbound destination, WAN or standby in these runs. All target parents existed before the measured storm. De novo creation races, provider retries, payload idempotency and the cost of retained deep histories require their own trials.

Each HTTP 201 was checked for the expected parent, tenant, resource, severity, event and text, plus provider ID for Zabbix. Its last receipt UUID and duplicate count were retained. Per parent the counts had to span 1 through the number of successful deliveries, with each client increasing. The final database row had to match the UUID and individual payload of the response with the highest count. At the midpoint, a distinct scoped operator issued one ordinary ACK and a separate authenticated GET confirmed the parent, status and single history entry. Requests starting after the ACK response had to retain it. The final matched recovery and repeated recovery had to close the same parent with counts 0 and 1 and preserve the ACK history. The same-resource foreign parent was read-denied in both directions and checked for any changed fields captured in the trace.

The raw traces record client start/end offsets, HTTP outcomes and semantic gates for every attempted duplicate. Lock samples every 50 ms report the fraction of observed ticks with at least one blocked client backend and the peak number blocked at a tick. They are sampled occupancy, separate from accumulated statement execution time. The statement groups cover the storm and the operator action plus readback. The CPU measure covers only Gunicorn workers. Physical WAL covers the database interval. The observer's own SQL for collecting locks ran in another database. Two short reversed rounds give a repeatability check for this fixture and limited evidence for rare tails or longer-term capacity.

## Reproduce

Use a disposable Linux host with Python 3.12, PostgreSQL 16 client and server tools including pg_stat_statements, and PgBouncer on PATH for the shared harness preflight. The measured database route uses the native pool. Use a full repository clone containing the exact Fastpath and stock builder commits. From the repository root, run the following commands.

```bash
rig=$(mktemp -d)
bash bench/stock_shift/build.sh "$rig"
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/16/bin
for route in generic zabbix; do
    "$rig/fastpath/venv/bin/python" -I bench/stock_shift/receiver_contention.py \
        --disposable-local --rig "$rig" --route "$route" | gzip -nc > "$route.json.gz"
    python bench/stock_shift/reduce_receiver_contention.py "$route.json.gz"
done
```

Add `--smoke` to the driver for a 1,000-row, three-second, one-round functional check. The reducer expects the full qualification dimensions. To inspect a single receipt, read `columns` and then the matching `arms[].requests[client][sequence-1]` record. The source-specific seed is available under `arms[].seeds`. Read `after_storm` before `after_recovery` when matching the last storm write. The first calibration marked an ACK as failed because it looked for an embedded alert in the ordinary action's success response. The qualification measures the acknowledgement and its explicit point-read separately. [Calibration run](https://github.com/steliosx/alerta-fastpath/actions/runs/47062656277) · [Qualified workflow source](https://github.com/steliosx/alerta-fastpath/tree/d2c56796467a3af55971cf3188f7a817b311aff2) · [Product source](https://github.com/steliosx/alerta-fastpath/tree/ee0a36cfec03187bd0c9863d9de663c9b92561b7).
