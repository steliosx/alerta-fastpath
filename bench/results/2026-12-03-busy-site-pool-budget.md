# Database slots when all desks move to one application instance

Native pooling with four database slots per application instance completed all 2,304 offered operations in each 24-second hot-instance trial at 96 offers/s. With only two slots per instance, putting all eight clients on one instance missed 4 and 65 offers across the two runs. ACK plus readback had the clearest penalty. Splitting the clients evenly allowed both native budgets to complete every offer.

| 96 offers/s | Total database slot budget | Offers missed per run | ACK and readback p95 per run, ms |
| --- | ---: | ---: | ---: |
| Native, balanced | 4 | 0 / 0 | 25.7 / 25.6 |
| Native, one busy | 4 | 65 / 4 | 206.2 / 146.9 |
| PgBouncer, balanced | 4 | 99 / 97 | 104.2 / 103.7 |
| PgBouncer, one busy | 4 | 115 / 123 | 144.5 / 142.9 |
| Native, balanced | 8 | 0 / 0 | 26.2 / 29.1 |
| Native, one busy | 8 | 0 / 0 | 30.1 / 29.8 |
| PgBouncer, balanced | 8 | 109 / 100 | 103.1 / 95.1 |
| PgBouncer, one busy | 8 | 107 / 109 | 106.8 / 140.2 |

Each native process received half the total budget. PgBouncer offered one shared transaction pool and Fastpath opened ordinary client connections to it. The counts include every scheduled lane, including both queue refreshes. Across all 16 trials at 48 offers/s both configurations completed every slot. At 96/s the four-slot PgBouncer configuration preserved more one-busy-instance ACK slots (1 / 4 misses versus native’s 48 / 4), while losing more total offers, mostly queue refreshes. An operator who values ACK confirmation should measure both admission and the tail. In this workload, four usable native slots at the busy instance let it serve the whole desk. Set the per-process budget from the busiest expected routing state, then verify that the sum across the deployment fits PostgreSQL’s limit.

## Workload and verification

Each of two real, separately started eight-thread Gunicorn processes connected to one PostgreSQL 16.16 writer on one hosted Linux machine. This isolates routing skew from WAN and promotion time. For each of 32 applications of the workload, a fresh copy of a 100,000-alert database served two customer queues, a detail reader, an ACK/readback client and four duplicate senders. The full legacy queue API ran on both configurations. Each instance denied the foreign-customer control. The offered slots included client-side omissions before HTTP. Both opposite orders exercised a different busy instance.

Of 55,296 offered operations, 54,368 completed. Direct verification reconciled 6,854 ACK histories and 27,647 duplicate receipts on 128 stored sender parents. Sampling every 100 ms found no excess over the assigned PostgreSQL backend budget. Samples can miss shorter transients. The table gives the two per-run nearest-rank p95s, measured from the scheduled time to the confirmed response. A lower p95 for admitted requests can coexist with missed work. Only two trials per cell were collected. The real multisite partition and promotion measurements are separate. [Partition and HAProxy readiness](https://github.com/steliosx/alerta-fastpath/pull/45)

## Repeat

The application revision was `ee0a36cfec03187bd0c9863d9de663c9b92561b7` and its tested wheel SHA-256 was `d9dc1b9241d005f9be699f6d127f27a1d26fb2117426369e00ae876a49fe957f`. The driver and workflow revision was `9612975a58c09aea19f9222619a82017861e07cd`. Run as an unprivileged user with the PostgreSQL server utilities and PgBouncer installed on a disposable host. Reuse the workflow’s pinned Python and wheel build steps.

```sh
git switch --detach 9612975a58c09aea19f9222619a82017861e07cd
mkdir -m 700 /tmp/fastpath-placement-rig
bash bench/stock_shift/build.sh /tmp/fastpath-placement-rig
/tmp/fastpath-placement-rig/fastpath/venv/bin/python -I bench/stock_shift/placement.py --disposable-local --rig /tmp/fastpath-placement-rig
```

[Full samples and backend observations](2026-12-03-busy-site-pool-budget.json.gz) · [Original hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47056168845)
