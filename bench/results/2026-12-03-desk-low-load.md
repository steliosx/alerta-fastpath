# Lower-load calibration for full Alerta desk traffic

Across two fresh hosted VMs and both phase orders, Fastpath met a 50 ms offer-to-result deadline for at least 99% of **each of eight lanes** at 32, 48, 64, 96 and 128 scheduled operations/s. Stock Alerta met the 250 ms deadline at 8, 12, 16, 20 and 24/s. Neither the 50 nor 100 ms target held for stock on both VMs at any tested rate. These are tested operating points. The grids do not overlap and neither application reached a failing upper point at 250 ms. In particular, the previous 60-second experiment recorded a 250 ms failure at stock 24/s on a different runner. [Lower-load hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47088732900) · [Earlier crossover and deadlines](2026-12-03-desk-capacity-deadlines.md)

| Deadline | Stock rates meeting 99% for every lane on both VMs | Fastpath rates meeting the same gate |
| --- | --- | --- |
| 50 ms | None | 32, 48, 64, 96, 128/s |
| 100 ms | None | 32, 48, 64, 96, 128/s |
| 250 ms | 8, 12, 16, 20, 24/s | 32, 48, 64, 96, 128/s |
| 500 ms | 8, 12, 16, 20, 24/s | 32, 48, 64, 96, 128/s |

All 215,040 full-panel offers finished within 250 ms, including 26,880 independently reconciled ACK histories and 107,520 confirmed duplicate receipts. Of 176,640 Fastpath offers, six finished after 50 ms; all six finished within 100 ms. At Fastpath 128/s, each order on the reverse-start VM recorded 1,919 of 1,920 east full-list requests within 50 ms. At stock 8/s, the first miss at 100 ms was the reverse-start VM's ACK lane, with 0 of 120 on time in its first order. All 120 eventually completed. At 50 ms, the forward-start VM had an east detail lane with 0 of 120 on time. There were no skipped offers or higher-rate passes after an earlier rate failed the cross-run criterion. [Forward-start full recording](2026-12-03-desk-low-rate-full-forward.json.gz) · [Reverse-start full recording](2026-12-03-desk-low-rate-full-reverse.json.gz)

At the highest tested rates, this is what an operator saw at p99. Each number is measured from the scheduled offer to the verified result, including the point read following an ACK. The two numbers in each cell are the two independent database clones on that VM, in execution order.

| VM | Stock 24/s, ACK p99 | Stock 24/s, east list p99 | Fastpath 128/s, ACK p99 | Fastpath 128/s, east list p99 |
| --- | ---: | ---: | ---: | ---: |
| Forward start | 86.1 / 86.6 ms | 24.4 / 24.2 ms | 6.8 / 6.8 ms | 12.5 / 12.3 ms |
| Reverse start | 159.2 / 163.4 ms | 44.4 / 43.7 ms | 18.8 / 18.3 ms | 28.5 / 28.6 ms |

## What ran

Two standard public four-CPU VMs each ran twenty 120-second phases, interleaving the products then reversing the entire sequence. Every phase used a fresh clone of a 100,000-alert database, the same four indexes, the full HTTP list with both count distributions, two Gunicorn workers with four threads each and the same built-in hooks. Four duplicate sender lanes used the common authenticated `POST /alert` endpoint. Checks compared every admitted receipt, final parent state and ACK history; the foreign alert lookup returned HTTP 404 in every phase. Stock used direct connections. Fastpath used an eight-slot native pool and paired counts. An additional four short functional phases reconciled all 512 smoke offers and were excluded from deadline scoring. [Pinned application build](https://github.com/steliosx/alerta-fastpath/blob/7583a515e034e7727d5aea591d49c43c13bb0ba8/bench/stock_shift/build.sh) · [Workload and checks](https://github.com/steliosx/alerta-fastpath/blob/7583a515e034e7727d5aea591d49c43c13bb0ba8/bench/stock_shift/deadline_capacity.py)

The threshold uses integer counts. For each lane in every repetition, `100 × on_time >= 99 × offered` must hold. At the lowest stock rate there were 120 offers per lane per repetition; two misses would fail it. The data establish these observed counts for a loopback single-primary workload. A production SLA also depends on the site's Python hooks, tenant distributions, storage, network and incident mix.

## Separate durable-commit observations

Before and after each ten-phase cycle, one PostgreSQL connection issued 64 individual INSERT/COMMIT transactions to a permanent table on the same cluster. A fresh connection checked that all sequence numbers had persisted. These probes ran while the desk workload was stopped and used a separate database. Eight full-panel probes verified 512 rows. Each worker recorded both COMMIT-only and INSERT-plus-COMMIT timing. With 64 observations and nearest-rank quantiles, each probe's p99 is its largest observation. [Probe source](https://github.com/steliosx/alerta-fastpath/blob/7583a515e034e7727d5aea591d49c43c13bb0ba8/bench/stock_shift/calibration_context.py)

| Hosted VM | Cycle | Before COMMIT p50 / p95 / p99 | After COMMIT p50 / p95 / p99 | CPU pressure, some | I/O pressure, some |
| --- | ---: | ---: | ---: | ---: | ---: |
| Intel Xeon 6975P-C, forward start | 1 | 67 / 71 / 105 µs | 68 / 82 / 125 µs | 0.231% | 0.148% |
| Same VM | 2 | 45 / 57 / 106 µs | 66 / 78 / 104 µs | 0.219% | 0.145% |
| AMD EPYC 7763, reverse start | 1 | 144 / 216 / 568 µs | 140 / 190 / 267 µs | 0.699% | 0.571% |
| Same VM | 2 | 139 / 187 / 290 µs | 175 / 260 / 337 µs | 0.683% | 0.556% |

PostgreSQL 16.16 reported `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_sync_method=fdatasync`, `commit_delay=0` and a 300-second checkpoint timeout on both hosts. There was no synchronous standby. Both VMs had four CPUs in their visible affinity set, no visible finite CPU quota or recorded cgroup CPU throttling, and zero host memory-pressure delta. Pressure percentages divide the kernel's cumulative stall-time change by the elapsed cycle time, including per-phase setup. The raw files preserve the sampled cgroup levels and full PostgreSQL settings. The quieter commit probes and the HTTP figures both varied between the two VMs. CPU model, storage, kernel and scheduling also varied together, so the effect of any single factor cannot be attributed from these measurements.

## Independently reproduce the audit

The manual workflow ran exact harness `7583a515e034e7727d5aea591d49c43c13bb0ba8`. Both workers built stock `ed6795f5515b4aee264535214e05400fa332f0e1` and Fastpath `51730b84031ffa70b50823f72899da8632665638`. Both archives and all prior minute-long observations identify wheel SHA-256 `0b861204aa7d39d1db2d2f12397c3fbf52bb07e76b5b6596c767126a31eed2d6` for stock and `7425846a9bef555cf506d7b53f5d853ac88c317a323ce2ef346d67d87c7dabe1` for Fastpath. [Exact manual workflow and build commands](https://github.com/steliosx/alerta-fastpath/blob/7583a515e034e7727d5aea591d49c43c13bb0ba8/.github/workflows/check.yml)

| Raw archive | Compressed bytes | SHA-256 |
| --- | ---: | --- |
| [Full, forward start](2026-12-03-desk-low-rate-full-forward.json.gz) | 665,824 | `1a75e438191a44b8dfcfb2dff87325e43626ac022638bfb2265b22deb3c93d20` |
| [Full, reverse start](2026-12-03-desk-low-rate-full-reverse.json.gz) | 739,389 | `8099bcf301462935b10c94ccb51eb5d6ba793fbf69f2e78832de26db2c12770b` |
| [Smoke, forward start](2026-12-03-desk-low-rate-smoke-forward.json.gz) | 4,358 | `2f2e5fe14fdeb208662e832128b6f373e8e25900c744d929a36a14cb7b5e7532` |
| [Smoke, reverse start](2026-12-03-desk-low-rate-smoke-reverse.json.gz) | 4,653 | `05d8daf8e8a558d4236fd8d4247578b62bfbf48f5d173bb2eba83685f524c844` |

The standard-library audit checks both full runs and both smokes. It independently recomputes timing quantiles, deadline counts, skipped slots, expected mutation identities, crossover order, durable-commit quantiles, persisted probe counts and per-cycle host-pressure deltas. Add `--json` for the per-runner scores and calibration details. [Auditor](../stock_shift/audit_refined_capacity.py)

```sh
python3 bench/stock_shift/audit_refined_capacity.py bench/results/2026-12-03-desk-low-rate-*.json.gz
```
