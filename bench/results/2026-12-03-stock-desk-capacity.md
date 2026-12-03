# How much desk work completes when senders are busy?

At 96 scheduled operations/s on 100,000 alerts, stock Python Alerta 9.1.0 completed 71–72 operations/s. All four sender streams kept up, but the desk missed 525 of its 864 scheduled ACKs across three repetitions. Fastpath using its native pool completed all 864 ACKs and all other scheduled work on the same public HTTP routes. The optional indexed first-page queue additionally reduced the busiest desk queue’s p95 from 78–81 ms to 3 ms. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47049572403) · [54 phase summaries](2026-12-03-stock-shift-capacity.json) · [All samples](2026-12-03-stock-shift-capacity.json.gz)

## Peak offered rate in this test

Ranges show the three independent 24-second phases at 96 offered operations/s. Each operation is a complete user task. In particular, an ACK includes its subsequent protected readback. Each queue and sender p95 column gives the slowest lane of that type in a repetition. Timing begins when the operation was scheduled, including any wait behind the preceding operation on its lane.

| Installed application and routing | Completed operations/s | Offered work completed | ACK plus readback p95 (ms) | Busiest queue p95 (ms) | Slowest sender p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stock, original indexes, direct PostgreSQL | 71.4–72.1 | 74.7–75.5% | 295–300 | 261–272 | 58 |
| Stock, ID-prefix index, direct | 71.1–72.1 | 74.3–75.5% | 306–322 | 266–272 | 57–60 |
| Stock, ID-prefix index, PgBouncer | 71.0–71.4 | 74.2–74.8% | 326–337 | 260–261 | 90–93 |
| Fastpath, ID-prefix index, PgBouncer | 91.0–91.5 | 95.1–95.6% | 106–123 | 180–186 | 63–66 |
| Fastpath, ID-prefix index, native pool | 96.0 | 100% | 28–29 | 78–81 | 18–20 |
| Fastpath, native pool, first-page queue and tenant ordering index | 96.0 | 100% | 7.4–7.5 | 2.9–3.0 | 3.9–4.0 |

The last arm changes the queue API and adds its supporting index together. The desk consumes ten ordered, customer-authorized rows. Sites that require the full list representation and immediate totals can use the preceding row to compare matching API contracts. At 96/s, the Fastpath/PgBouncer arm completed every ACK and sender operation and missed 318 queue refreshes out of 1,728. The native-pool results apply to one application worker with at most eight simultaneous client operations. Multiply per-process pool settings by the total workers before sizing a real deployment.

## Rates and reconciliation

The driver offered 16, 48 and 96 operations/s to eight independent lanes. One connection was opened per HTTP request. The two queues, detail, ACK+readback and four sender clients had independent scoped credentials and at most one operation each in flight. A busy lane skips a time slot once the following slot starts. A missed offer therefore means a task the driver never submitted. Each completed sender POST returned a distinct receipt ID, matched the stored parent and customer, and advanced the expected count by one. Every completed ACK returned the correct state and had exactly one matching action history on the writer. A foreign-customer detail read returned 404 in every phase.

Across the 54 phases, 63,574 of 69,120 offers completed, including 34,560 confirmed sender writes and 7,015 ACKs. All 5,546 missed offers came from desk lanes. Each phase used a fresh analyzed database clone, a warmed application and the same five built-in plugins. The runner rotated arm and rate order across repetitions. Stock and Fastpath were installed from separate wheels with the same pinned dependencies.

For a deployment choosing its own objective, the summary includes an **illustrative** rule calculated after the run: every lane completes at least 99% of offers and has offer-to-result p95 at most 250 ms. All six arms passed all three repeats at 16/s. At 48/s stock direct passed two of three repeats, stock through PgBouncer passed none, and all three Fastpath configurations passed every repeat. At 96/s both native Fastpath configurations passed every repeat. This grid stops at 96/s. It does not identify maximum capacity or imply tenfold throughput. For a saturation rate, see the [eight-sender saturation trial](2026-12-03-stock-duplicate-capacity.md).

## Reproduce

The exact driver is `43229d7a7a50265a5fdf1560212248526bb2dfd5`. It installs stock Alerta `ed6795f5515b4aee264535214e05400fa332f0e1` and Fastpath `ee0a36cfec03187bd0c9863d9de663c9b92561b7`. It ran on standard hosted Ubuntu with PostgreSQL 16, one eight-thread Gunicorn process and private disposable databases. The result includes the exact wheel SHA-256 values, PostgreSQL build and raw scheduled-slot, elapsed and service-time samples. The wheel predates the compact four-field operator confirmation. Using the full readback on every arm keeps the ACK contract matched. [Build and workload](https://github.com/steliosx/alerta-fastpath/tree/43229d7a7a50265a5fdf1560212248526bb2dfd5/bench/stock_shift) · [Runner configuration](https://github.com/steliosx/alerta-fastpath/blob/43229d7a7a50265a5fdf1560212248526bb2dfd5/.github/workflows/check.yml)
