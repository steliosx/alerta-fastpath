# Choosing an index for a filtered operator queue

For a large single-customer desk on 100,000 alerts, an exact open-status page took 15–16 ms before emphasizing the existing customer predicate and 1.8–1.9 ms after doing so with a matching composite index. A global time index by itself produced the opposite result for a small customer's critical queue. Across PostgreSQL 16, 18 and 19, its first page went from 4–5 ms to 15–24 ms. The underlying responses were identical. Deploy a filter-specific optimization only after verifying the index, data distribution and actual filters.

| Query and available index | First page median, ms | First-page shared buffer visits |
| --- | ---: | ---: |
| Large customer, open, full customer/status/time/ID | 14.8–16.4 → 1.8–1.9 | 4,247 → 10 |
| Large customer, old ACK, same index | 4.6–5.8 → 1.8–1.9 | 521 → 13 |
| Large customer, normal severity, customer/severity/time/ID | 23.0–29.8 → 1.7–1.9 | about 9,200 → 10 |
| Small customer, critical, global time/ID only | 4.1–4.9 → 15.4–23.7 | PG18 7,279 → 9,181 |
| Large customer, open, partial open customer/time/ID index | 13.5–17.0 → 1.9 | 4,231 → 10 |

The measured hint adds a bound scalar equality for the single authorized customer while keeping the original customer predicate. Pages fetch eleven rows to return up to ten and indicate continuation. The large customer held 60% of alerts, the small customer 10% and the foreign control 30%. Mixed-customer queries retained their original SQL. The full composite index took 8.26 MiB on this fixture. The open-only partial index took 1.92 MiB and covered only that status. With only a customer/time index the first old-ACK page could touch 35,477 blocks; its continuation took a cheaper seek. Include page one and older status values in a rollout trial.

These 15,552 authenticated HTTP calls ran in two opposite orders on three hosted PostgreSQL majors, each using its own runner. The driver compared ID order, customer, filter and lookahead against an independent query and followed live signed cursors. Each engine/index/scope/filter/page combination has sixteen timing samples. The supplied p95 is the slowest of those observations. These were warm, serial reads on an immutable fixture. The measurements exclude concurrent mutations, index maintenance, CPU and standby replay. Buffer visits can count repeat accesses to one page.

## Reproduce

Check out `40ef00df9f405de8d7d4c0a1e0ac429cc22ca2c9`, install the locked Python dependencies and the matching PostgreSQL major, set `FASTPATH_PG_BINDIR` to its server binaries, then run `python bench/filtered_desk_order.py --disposable-local`. Use an unprivileged process and disposable database. Repeat with your fraction of open, expired and ACKed alerts and the indexes you already operate.

[All 486 comparisons](2026-12-03-filtered-operator-queues.tsv) · Complete samples and first-page plans for [PG16](2026-12-03-filtered-operator-queues-pg16.json.gz), [PG18](2026-12-03-filtered-operator-queues-pg18.json.gz) and [PG19](2026-12-03-filtered-operator-queues-pg19.json.gz) · [Hosted execution](https://github.com/steliosx/alerta-fastpath/actions/runs/47056822686)
