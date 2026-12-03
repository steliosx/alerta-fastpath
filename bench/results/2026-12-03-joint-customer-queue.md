# Queues shared by several customers

On a 100,000-alert fixture, the slowest two-customer desk owned one large and one small customer. With a customer ordering index already installed, fetching its ten most recent alerts fell from 26.6–29.0 ms to 1.73–1.78 ms p95 on PostgreSQL 18.7. On PostgreSQL 19.0 the same change took 23.0–23.3 ms to 2.10–2.13 ms. The candidate asks for at most eleven alerts from each authorized customer and combines those short lists. The first-page query touched 27 shared buffers instead of 9,181 on both releases. [Hosted runs for both versions](https://github.com/steliosx/alerta-fastpath/actions/runs/47053822011)

| Customers visible to the desk | PG 18.7 p95 before → after (ms) | PG 19.0 p95 before → after (ms) | First-page shared buffers before → after |
| --- | ---: | ---: | ---: |
| Two smaller customers | 2.68–2.88 → 2.01–2.14 | 3.45–3.52 → 2.38–2.39 | 1,215 → 34 |
| One large, one small | 26.60–29.00 → 1.73–1.78 | 23.03–23.34 → 2.10–2.13 | 9,181 → 27 |
| Eight smaller customers | 5.10–5.70 → 1.79–2.37 | 5.51–5.61 → 2.03–2.31 | 2,025 → 113 |
| Sixteen smaller customers | 6.95–7.04 → 1.86–2.06 | 8.54–8.68 → 2.32–2.69 | 2,641 → 226 |

Each range spans two opposite-order repetitions with 20 HTTP timings per page and condition. Reads also covered duplicate, single, missing and 17-customer scopes and an unrestricted administrator. Across both database versions all sixteen runs returned the same digest of every public alert field and lookahead at page sizes 10 and 100, including continuation pages and equal receipt times. A cursor for a different principal was rejected. After transfer, deletion and a newer-than-cutoff receipt, a fresh continuation agreed with an independent database query. The product source is `cf3440edf52c443931febf2989b2c7b48a9758bb`; its application tree matches the database runner. [Exact harness](https://github.com/steliosx/alerta-fastpath/blob/1ec2c6ac80a9cc7607ca5cc8c870e78c18a596ca/bench/multi_customer_queue.py) · [PG 18 samples](2026-12-03-joint-queue-pg18.json.gz) · [PG 19 samples](2026-12-03-joint-queue-pg19.json.gz)

## When a global queue index already serves the desk

A separate PostgreSQL 18.7 trial mixed two desks with the real generic and Zabbix webhook routes. Each of the four clients offered 16 operations/s. All 20,736 scheduled tasks completed and 10,368 timed writes reconciled. The table shows the full range of offer-to-response p95 across three 18-second repetitions. This earlier driver used the same stock authorization predicate and per-customer query. The final product additionally protects custom predicates and bindings.

| Ordering indexes and query | Large + small desk p95 (ms) | Eight-customer desk p95 (ms) | Additional index size | WAL per confirmed sender copy (bytes) |
| --- | ---: | ---: | ---: | ---: |
| Neither | 47.0–49.0 | 46.7–47.3 | 0 | 450–816 |
| Global receipt + ID | 8.9–9.0 | 8.9–9.1 | 6.49 MiB | 942–979 |
| Customer + receipt + ID, original query | 34.9–35.1 | 20.1–20.9 | 7.38 MiB | 948–986 |
| Customer + receipt + ID, bounded per customer | 9.1–9.5 | 9.2–9.5 | 7.38 MiB | 952–981 |
| Both indexes, original query | 9.0–9.3 | 9.0–9.1 | 13.88 MiB | 1,086–1,440 |
| Both indexes, bounded per customer | 9.2–9.3 | 9.3–9.4 | 13.88 MiB | 1,177–1,726 |

A global index served these active customers as quickly as the bounded lookup. Adding the second index offered no measured advantage at this load and generated more WAL. Sites with few recent alerts for a customer should test that distribution separately. The WAL figures include checkpoint effects and all four streams’ database activity. [Layout run](https://github.com/steliosx/alerta-fastpath/actions/runs/47053530378) · [Exact mixed driver](https://github.com/steliosx/alerta-fastpath/blob/5a6c6b6d899591e310a878c15d65408444b141e3/bench/multi_customer_load.py) · [Layout samples](2026-12-03-joint-queue-layout.json.gz)
