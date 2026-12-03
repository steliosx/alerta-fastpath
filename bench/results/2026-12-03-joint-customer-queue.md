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

## When the last matching alert is old

The activity distribution reversed the index choice. Two long-inactive customers had their tenth newest alert 98,445 rows down the global receipt order. With the global index their authenticated desk took 57.8–58.5 ms p95. The tenant index with the bounded query returned the same ten alerts in 10.0–10.6 ms. In contrast, eight customers scattered through recent traffic had their tenth match just 399 rows down. Their global-index p95 was 9.4–10.0 ms.

| Index and query | Long-inactive desk p95 (ms) | Scattered recent desk p95 (ms) | WAL per confirmed sender copy (bytes) |
| --- | ---: | ---: | ---: |
| Neither | 66.8–79.8 | 48.7–53.0 | 497–561 |
| Global, original query | 57.8–58.5 | 9.4–10.0 | 941–948 |
| Tenant, original query | 11.4–12.1 | 13.1–13.8 | 935–995 |
| Tenant, bounded per customer | 10.0–10.6 | 10.4–10.7 | 961–1,041 |
| Both, original query | 57.6–61.2 | 9.4–9.7 | 1,078–1,972 |
| Both, bounded per customer | 10.1–10.4 | 10.5–10.7 | 1,190–1,201 |

The global and tenant indexes together still produced a slow inactive desk on the original query. Merely adding indexes can leave PostgreSQL choosing the global order. With 16 scheduled requests/s on each of two desks and two senders, this panel completed 20,735 of 20,736 scheduled tasks. The original query with both indexes missed one inactive-desk slot. All 10,368 timed webhook receipts committed and reconciled. Each phase used a fresh clone, the same four application slots and the same synthetic sender payloads. The application tree exactly matches the qualified product. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47055313544) · [Exact harness](https://github.com/steliosx/alerta-fastpath/blob/0fa61a58c83c7589f6fd0270108be10cf179a208/bench/multi_customer_load.py) · [All four stream timings](2026-12-03-joint-queue-quiet.json.gz)
