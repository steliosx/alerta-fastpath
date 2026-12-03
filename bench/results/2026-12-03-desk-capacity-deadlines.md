# How much mixed desk traffic finishes on time?

The lower-load calibration found repeatable points on two additional four-CPU VMs. Over four 120-second measurements at each tested rate, Fastpath met 99% per lane within 50 ms through 128 scheduled operations/s, and stock Alerta met 250 ms through 24/s. All 215,040 offers completed within 250 ms. Stock at 24/s had previously failed one other VM, and the applications used different rate grids. Use these measured points to choose an initial site trial. [Two-minute calibration, operator p99s, durable PostgreSQL probes and raw data](2026-12-03-desk-low-load.md)

Two 60-second crossover runs did **not** reproduce the earlier eightfold capacity estimate. At a 250 ms deadline, one four-CPU runner passed all tested rates in both execution orders, including stock Alerta at 56 operations/s and Fastpath at 320/s. On the other runner, even stock at 24/s and Fastpath at 192/s missed the requirement that every lane complete at least 99% of its offers on time. The accepted writes and ACK histories reconciled on both machines. That experiment did not test rates below its respective starting points. [Minute-long crossover](https://github.com/steliosx/alerta-fastpath/actions/runs/47082236914) · [35-minute head-to-head at an identical offered rate](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

## Minute-long crossover with two workers and four threads each

Both hosted VMs ran the complete grid in both orders, for four observations per application and rate. Each phase received a fresh 100,000-alert clone. Eight lanes independently offered two complete tenant lists with exact counts, one alert detail, one ACK followed by committed readback, and duplicate writes to four separate parent alerts over the common Alerta `POST /alert` route. The synthetic senders in this particular study exercised the common intake API. The comparison used the same four PostgreSQL indexes, full responses, authentication and built-in plugin configuration in both arms. Stock used direct connections. Fastpath used the native pool and paired exact counts. [Workload](https://github.com/steliosx/alerta-fastpath/blob/8db47bae7e80dde5663df33650bbef9072d99f75/bench/stock_shift/run.py)

The tested stock rates were **24, 32, 36, 40, 44, 48 and 56/s**. Fastpath rates were **192, 224, 240, 256, 272, 288 and 320/s**. Each cell below gives the highest passing rate across the indicated runner's two orders. The last column requires all four observations. No higher passing point followed a failure within any of these columns.

| Deadline from scheduled offer | Stock, forward-start VM | Stock, reverse-start VM | Fastpath, forward-start VM | Fastpath, reverse-start VM | Passed on both VMs |
| --- | ---: | ---: | ---: | ---: | --- |
| 50 ms | None | None | 320/s | None | Neither application |
| 100 ms | 24/s | None | 320/s | None | Neither application |
| 250 ms | 56/s | None | 320/s | None | Neither application |
| 500 ms | 56/s | None | 320/s | None | Neither application |

The first failing rate across both VMs was the lowest offered for each application at every deadline. The table gives the worst individual lane at that rate. A skipped slot has no completion. A late slot completed successfully after the deadline. For a tie, the auditor selects the first lane in the workload definition. [Recompute every rate and order](../stock_shift/audit_refined_capacity.py)

| Deadline | Stock 24/s, on time / offered | Skipped / late | Fastpath 192/s, on time / offered | Skipped / late |
| --- | --- | ---: | --- | ---: |
| 50 ms | East detail 0 / 180 | 0 / 180 | ACK 752 / 1,440 | 398 / 290 |
| 100 ms | ACK 4 / 180 | 1 / 175 | ACK 896 / 1,440 | 426 / 118 |
| 250 ms | ACK 154 / 180 | 2 / 24 | ACK 989 / 1,440 | 426 / 25 |
| 500 ms | ACK 175 / 180 | 2 / 3 | ACK 1,010 / 1,440 | 426 / 4 |

The old headline compared stock at 32/s with Fastpath at 256/s using a 250 ms deadline. On the forward-start VM the stock ACK lane reached 240/240 in each order. Fastpath reached 1,920/1,920 in each. On the reverse-start VM, stock reached 180/240 and 182/240, and Fastpath reached 1,121/1,920 and 1,341/1,920. Merely increasing the deadline cannot recover offers the client skipped while a previous operation was still outstanding. The logs capture four available CPUs on each VM; they do not establish a cause for the difference between machines. Each application used a separate fine rate grid, so these figures cannot establish a same-load speed ratio. [Forward-start observations](2026-12-03-desk-refinement-full-forward.json.gz) · [Reverse-start observations](2026-12-03-desk-refinement-full-reverse.json.gz)

Across the 56 measured phases, **435,145 of 497,280 offers completed**; 62,135 slots were skipped. Five skips were on the forward-start VM and 62,130 on the reverse-start VM. The harness independently reconciled 51,402 confirmed ACKs with exactly one matching SQL history entry for each ID, and 219,965 individual HTTP duplicate receipts against the four stored parent IDs, exact final counts and last-receipt IDs in each phase. All foreign controls returned HTTP 404. The four preliminary smoke phases completed all 512 offers, including 64 ACKs and 256 duplicate receipts. Smokes are excluded from capacity scoring.

The offline audit rechecks every offered slot and completed sample, both latency columns' nearest-rank quantiles, the per-lane deadline totals and the exported mutation counts. It independently reconstructs the expected ACK IDs and each sender's immutable IDs from the named fixture and admitted slot numbers. The live runner performed the SQL verification before cleanup. Per-ID database rows were not exported. The exact pass rule is `100 × on_time >= 99 × offered` separately for each of eight lanes in each of four repetitions. The exported timings have microsecond precision.

### Recheck the minute-long run

The hosted run built stock `ed6795f5515b4aee264535214e05400fa332f0e1` and Fastpath `51730b84031ffa70b50823f72899da8632665638` from archive on both VMs. Both recorded PostgreSQL 16.16. The four exports contain matching stock and Fastpath wheel hashes `0b861204aa7d39d1db2d2f12397c3fbf52bb07e76b5b6596c767126a31eed2d6` and `7425846a9bef555cf506d7b53f5d853ac88c317a323ce2ef346d67d87c7dabe1`. The compressed bytes were recovered unchanged from both the hosted job log and its per-step log. [Exact driver](https://github.com/steliosx/alerta-fastpath/blob/8db47bae7e80dde5663df33650bbef9072d99f75/bench/stock_shift/deadline_capacity.py) · [Exact workflow with build and replay commands](https://github.com/steliosx/alerta-fastpath/blob/8db47bae7e80dde5663df33650bbef9072d99f75/.github/workflows/check.yml)

| Raw archive | Bytes | SHA-256 of compressed bytes |
| --- | ---: | --- |
| [Full, forward start](2026-12-03-desk-refinement-full-forward.json.gz) | 1,603,653 | `f55bf4d5842b8aa2e8d3786a6b8975c0fc5dc9e2572a3c06f2c2f0909b6d42e9` |
| [Full, reverse start](2026-12-03-desk-refinement-full-reverse.json.gz) | 1,507,143 | `ff02595aa8dd64ca06e4bed5818c035d678ba4d122db2f76c8d0ed6360df80a0` |
| [Smoke, forward start](2026-12-03-desk-refinement-smoke-forward.json.gz) | 3,095 | `848f43bdd89481847b5a058d883125cdd624491975170b800e269bd45bb35a5b` |
| [Smoke, reverse start](2026-12-03-desk-refinement-smoke-reverse.json.gz) | 3,512 | `45c8d0f7d38c55995e5d7595c2e142ed211c1b00e894fa774a40b55daff440fb` |

```sh
python3 bench/stock_shift/audit_refined_capacity.py bench/results/2026-12-03-desk-refinement-*.json.gz
```

Add `--json` to inspect the first miss, any later passing rates, and each repetition's limiting lane, including its scheduled, on-time, skipped and late counts. To locate a repeatable 250 ms capacity for a particular installation, begin below the lowest rate that failed on its slower instance, then replay the same offered rates against both applications.

## Earlier 25-second exploration

On four-CPU hosted runners with 100,000 alerts and the same full public API, two Fastpath workers with four threads each completed at least 99% of every operation class within 250 ms at 256 total scheduled operations/s. Tuned upstream Alerta with the same worker shape met that gate through 32/s. These are the largest tested rates that passed on both machines in this short study. The result is an eightfold difference between measured points. [Hosted study](https://github.com/steliosx/alerta-fastpath/actions/runs/47076858743) · [Longer 35-minute comparison at identical offered load](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

### Earlier worker layouts and deadlines

Each time budget below is measured from the time a task was supposed to begin until its verified result. A skipped slot therefore fails every deadline. The threshold must be met separately by both full queue lanes, a full alert-detail lane, confirmed ACK/readback and each of four duplicate sender lanes. Both independently measured runs must pass. A fast sender cannot compensate for a late operator ACK.

| Installed application | Gunicorn workers × threads | 50 ms | 100 ms | 250 ms | 500 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stock Alerta, direct PostgreSQL, four tuned indexes | 1×8, 2×4 or 4×2 | None | None | 32/s | 32/s |
| Fastpath, native pool and paired exact counts, same indexes | 1×8 | 192/s | 192/s | 192/s | 192/s |
| Same Fastpath settings | 2×4 | 256/s | 256/s | 256/s | 256/s |
| Same Fastpath settings | 4×2 | 256/s | 256/s | 256/s | 256/s |

The stock grid was 16, 32, 48, 64, 80, 96 and 128/s. The Fastpath grid was 64, 96, 128, 160, 192, 256 and 320/s. At the lowest stock rate on the forward runner, none of the 50 ACK/readbacks in each worker shape finished within 100 ms. At 48/s with 2×4, 63 of 150 finished within 250 ms. For Fastpath 2×4 at 256/s every lane finished all its offers within 100 ms on both runners; at 320/s the forward runner's busy queue reached only 829 of 1,000 within that deadline. The reverse runner met all the gates at 320/s with the same configuration.

The short study selected 2×4 for the crossover because its worker memory was lower. At 256/s its total proportional worker memory was 98.6–98.7 MiB, against 179.7–179.8 MiB for 4×2. The extra processes helped the busy queue at 320/s on the slower runner, but still missed the chosen target. In a receiver-heavy deployment the separate hot-parent study favored four workers. An application's total PostgreSQL session budget and the busiest surviving instance still matter. [Real Zabbix and generic receiver contention](https://github.com/steliosx/alerta-fastpath/blob/0302a9a56ee3d4ef3b638855c98934f5cb4f1fa4/bench/results/2026-12-03-receiver-contention.md)

### What ran in the earlier study

Two separate standard public runners each ran 42 fresh-clone 25-second phases in opposite orders. The full panels offered 252,000 operations, completed 241,689, and independently reconciled 27,057 ACK histories and 124,834 duplicate receipts. Each client also received the exact authorized page and counts and the foreign-tenant control returned HTTP 404. The stock wheel was built from the upstream source import. Fastpath was built from the application revision used in the short desk study. The raw records contain both wheel hashes and revisions. All profiles had eight worker threads, the same four schema indexes, two tenant desks, the same built-in site hooks and the same database server configuration. Only Fastpath used an eight-slot persistent native pool with paired counts. The stock installation used direct per-request connections. This measures the deployed combinations. The earlier trial separates PgBouncer, native pooling, ordinary versus paired counts and the optional slim response. [Detailed control configurations](https://github.com/steliosx/alerta-fastpath/blob/84255f640a1cc805c3116376dc02ef69ad93924d/bench/results/2026-12-03-stock-desk-pilot.md)

Each of the eight independent lanes has one outstanding operation. Clients drop slots that became stale while the preceding task was running. Each profile has one shared primary, synthetic tenant distributions, loopback HTTP, a warmed database and both the application and PostgreSQL on the same four CPUs. The 25-second runs identify promising configurations. A site's TLS, Python plugins, incident bursts, network, stale replicas and long-shift demand need separate replay. The two runs combine different runner hardware environments and opposite orders. The spread at 320/s illustrates why a single faster run can overstate capacity.

### Recheck the earlier 25-second threshold

With the raw files from this commit, the standard-library auditor can change the percentage and deadline without re-running GitHub. Set the budget for the actual operator and sender objectives; the table above applies one common threshold.

```sh
python3 bench/stock_shift/audit_deadline_capacity.py \
  --deadline-ms 250 --percentage 99 \
  bench/results/2026-12-03-desk-capacity-*.json.gz
```

For a fresh service trial, use harness `9ced3e8e8b70c3885f5e5680f189a2a33ccc27dc`. Build both wheels with `bash bench/stock_shift/build.sh /private/rig` using a private empty directory. Run `/private/rig/fastpath/venv/bin/python -I bench/stock_shift/deadline_capacity.py --disposable-local --rig /private/rig --order forward` and repeat using `--order reverse`. The harness creates disposable PostgreSQL data, starts private workers, and verifies every accepted action. The output preserves the offered slot, time from offer to verified result and actual service time for each completed operation. [Forward evidence](2026-12-03-desk-capacity-full-forward.json.gz) · [Reverse evidence](2026-12-03-desk-capacity-full-reverse.json.gz)
