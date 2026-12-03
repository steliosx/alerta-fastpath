# How much mixed desk traffic finishes on time?

On four-CPU hosted runners with 100,000 alerts and the same full public API, two Fastpath workers with four threads each completed at least 99% of every operation class within 250 ms at 256 total scheduled operations/s. Tuned upstream Alerta with the same worker shape met that gate through 32/s. These are the largest tested rates that passed on both machines in this short study. The result is an eightfold difference between measured points. [Hosted study](https://github.com/steliosx/alerta-fastpath/actions/runs/47076858743) · [Longer 35-minute comparison at identical offered load](https://github.com/steliosx/alerta-fastpath/blob/1dbcf5e454ca5a986977bb13463dffb37db4c117/bench/results/2026-12-03-sustained-stock-desk.md)

## Choose the desk's deadline first

Each time budget below is measured from the time a task was supposed to begin until its verified result. A skipped slot therefore fails every deadline. The threshold must be met separately by both full queue lanes, a full alert-detail lane, confirmed ACK/readback and each of four duplicate sender lanes. Both independently measured runs must pass. A fast sender cannot compensate for a late operator ACK.

| Installed application | Gunicorn workers × threads | 50 ms | 100 ms | 250 ms | 500 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stock Alerta, direct PostgreSQL, four tuned indexes | 1×8, 2×4 or 4×2 | None | None | 32/s | 32/s |
| Fastpath, native pool and paired exact counts, same indexes | 1×8 | 192/s | 192/s | 192/s | 192/s |
| Same Fastpath settings | 2×4 | 256/s | 256/s | 256/s | 256/s |
| Same Fastpath settings | 4×2 | 256/s | 256/s | 256/s | 256/s |

The stock grid was 16, 32, 48, 64, 80, 96 and 128/s. The Fastpath grid was 64, 96, 128, 160, 192, 256 and 320/s. At the lowest stock rate on the forward runner, none of the 50 ACK/readbacks in each worker shape finished within 100 ms. At 48/s with 2×4, 63 of 150 finished within 250 ms. For Fastpath 2×4 at 256/s every lane finished all its offers within 100 ms on both runners; at 320/s the forward runner's busy queue reached only 829 of 1,000 within that deadline. The reverse runner met all the gates at 320/s with the same configuration.

The best first pilot for this particular four-CPU mix is 2×4. At 256/s its total proportional worker memory was 98.6–98.7 MiB, against 179.7–179.8 MiB for 4×2. The extra processes helped the busy queue at 320/s on the slower runner, but still missed the chosen target. In a receiver-heavy deployment the separate hot-parent study favored four workers. An application's total PostgreSQL session budget and the busiest surviving instance still matter. [Real Zabbix and generic receiver contention](https://github.com/steliosx/alerta-fastpath/blob/0302a9a56ee3d4ef3b638855c98934f5cb4f1fa4/bench/results/2026-12-03-receiver-contention.md)

## What ran

Two separate standard public runners each ran 42 fresh-clone 25-second phases in opposite orders. The full panels offered 252,000 operations, completed 241,689, and independently reconciled 27,057 ACK histories and 124,834 duplicate receipts. Each client also received the exact authorized page and counts and the foreign-tenant control returned HTTP 404. The stock wheel was built from the upstream source import. Fastpath was built from the application revision used in the short desk study. The raw records contain both wheel hashes and revisions. All profiles had eight worker threads, the same four schema indexes, two tenant desks, the same built-in site hooks and the same database server configuration. Only Fastpath used an eight-slot persistent native pool with paired counts. The stock installation used direct per-request connections. This measures the deployed combinations. The earlier trial separates PgBouncer, native pooling, ordinary versus paired counts and the optional slim response. [Detailed control configurations](https://github.com/steliosx/alerta-fastpath/blob/84255f640a1cc805c3116376dc02ef69ad93924d/bench/results/2026-12-03-stock-desk-pilot.md)

Each of the eight independent lanes has one outstanding operation. Clients drop slots that became stale while the preceding task was running. Each profile has one shared primary, synthetic tenant distributions, loopback HTTP, a warmed database and both the application and PostgreSQL on the same four CPUs. The 25-second runs identify promising configurations. A site's TLS, Python plugins, incident bursts, network, stale replicas and long-shift demand need separate replay. The two runs combine different runner hardware environments and opposite orders. The spread at 320/s illustrates why a single faster run can overstate capacity.

## Repeat with a site's own threshold

With the raw files from this commit, the standard-library auditor can change the percentage and deadline without re-running GitHub. Set the budget for the actual operator and sender objectives; the table above applies one common threshold.

```sh
python3 bench/stock_shift/audit_deadline_capacity.py \
  --deadline-ms 250 --percentage 99 \
  bench/results/2026-12-03-desk-capacity-*.json.gz
```

For a fresh service trial, use harness `9ced3e8e8b70c3885f5e5680f189a2a33ccc27dc`. Build both wheels with `bash bench/stock_shift/build.sh /private/rig` using a private empty directory. Run `/private/rig/fastpath/venv/bin/python -I bench/stock_shift/deadline_capacity.py --disposable-local --rig /private/rig --order forward` and repeat using `--order reverse`. The harness creates disposable PostgreSQL data, starts private workers, and verifies every accepted action. The output preserves the offered slot, time from offer to verified result and actual service time for each completed operation. [Forward evidence](2026-12-03-desk-capacity-full-forward.json.gz) · [Reverse evidence](2026-12-03-desk-capacity-full-reverse.json.gz)
