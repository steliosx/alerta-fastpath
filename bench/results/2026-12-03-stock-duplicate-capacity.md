# Eight senders repeating alerts on stock Alerta and Fastpath

Eight independent senders submitted as soon as the previous full HTTP receipt arrived. On a 100,000-alert database with one eight-thread Gunicorn process, Fastpath with its native pool delivered 232–296 confirmed duplicates/s with distinct API keys and 275–311/s with a shared key. With the same eight senders and stock Alerta 9.1.0, the ranges were 129–155/s and 92–134/s respectively. Repetition-matched gains were 1.5–2.3× and 2.2–3.3×. Across 36 phases, all 136,366 timed writes reconciled. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47051165278) · [Phase-level data](2026-12-03-stock-duplicate-capacity.json) · [All client timings](2026-12-03-stock-duplicate-capacity.json.gz)

| Installed application and connectivity | Distinct keys, duplicates/s | Shared key, duplicates/s | Distinct-key HTTP p99, ms | Shared-key HTTP p99, ms |
| --- | ---: | ---: | ---: | ---: |
| Stock, original indexes, direct | 129–155 | 92–134 | 86–362 | 219–291 |
| Stock, ID-prefix index, direct | 118–156 | 93–123 | 92–276 | 222–433 |
| Fastpath, ID-prefix index, direct | 136–184 | 151–190 | 89–376 | 94–239 |
| Stock, ID-prefix index, PgBouncer | 118–121 | 84–111 | 144–239 | 267–523 |
| Fastpath, ID-prefix index, PgBouncer | 131–143 | 139–154 | 189–279 | 134–164 |
| Fastpath, ID-prefix index, native pool | 232–296 | 275–311 | 117–268 | 102–144 |

A shared credential adds a potential row lock independent of alert lock contention. Each stream owned its own alert parent in both modes. The stock application spent an aggregate 11.18 ms of credential-statement execution per shared-key receipt versus 0.08 ms with individual keys. For native Fastpath those figures were 2.62 and 0.03 ms. These are summed PostgreSQL statement timings divided by accepted receipts. More than one session can run or wait at once. Shared credentials also change cache locality, so the two modes do not isolate a pure locking cost.

Stock executed three alert UPDATE statements per accepted copy and wrote 824–885 WAL bytes/copy on the unindexed control. Fastpath native executed one alert UPDATE and wrote 601–624 WAL bytes/copy across both key modes. WAL includes other statements, index maintenance and full-page images; the full dataset breaks down database calls, execution times and blocks by stage. The distinct-key p99 ranges overlap substantially. Choose a deployment against its own tail-latency and throughput targets.

## Reproduce and check the contract

The manual job built independently installed wheels from stock `ed6795f5515b4aee264535214e05400fa332f0e1` and Fastpath `ee0a36cfec03187bd0c9863d9de663c9b92561b7`, with matched dependencies and the same five built-in plugins. PostgreSQL 16 ran on the same hosted machine as Gunicorn and the client. Each of the 36 phases used a fresh analyzed clone and ran for 24 seconds. Arm and credential order rotated. Every 201 response had to identify the authorized customer, parent, resource, exact provider receipt ID and next duplicate count. The final eight PostgreSQL rows had to match the clients’ last receipts and counts. Each write used a new HTTP connection and requested the full alert. [Exact harness](https://github.com/steliosx/alerta-fastpath/tree/77644aacb94a2881a07ec7dc9727c9145b0008b8/bench/stock_shift)

These estimates apply to the tested process shape, eight active streams and shallow repeat-only histories. The complementary mixed trial reports scheduled desk work missed under load. [Desk and sender demand](2026-12-03-stock-desk-capacity.md)
