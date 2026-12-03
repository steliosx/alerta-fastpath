# Operator ACK confirmation on a 50 ms connection

A desk acknowledging a synthetic alert with 100 history entries saw confirmation in **110.55 ms** with the four-field readback, down from **208.25 ms** with full detail. Median browser-reported transfer for that separate GET fell from **120,528 to 471 bytes**. With only two history entries, confirmation times were within one millisecond. The operator still sees the resource name and the latest committed status. [Hosted measurements](https://github.com/steliosx/alerta-fastpath/actions/runs/47049475648) · [Raw sample pairs](2026-12-03-operator-ack-readback.json.gz).

| Median per request | 2 entries, full → projected | 100 entries, full → projected |
|---|---:|---:|
| Click to confirmation | 111.65 → 110.65 ms | 208.25 → 110.55 ms |
| Readback HTTP duration | 52.95 → 53.20 ms | 149.90 → 53.30 ms |
| Readback worker CPU through response headers | 1.50 → 1.34 ms | 5.70 → 3.68 ms |
| Browser transfer including its header allowance | 916 → 474 B | 120,528 → 471 B |
| Encoded readback body | 616 → 174 B | 120,228 → 171 B |
| Decoded readback body | 1,499 → 174 B | 236,294 → 171 B |
| Action HTTP duration before the readback | 55.20 → 54.90 ms | 54.80 → 55.00 ms |

Across the eight matched deep cases the median paired improvement was 97.05 ms to visible confirmation. The slowest full-detail case took 278.90 ms, including a 127.40 ms action response. The slowest projected confirmation took 114.70 ms. The implementation changes the representation of the independent GET. It still reads the full row, calls the site's alert serializer and emits just the four selected fields, so the worker still pays for materializing the history. These measurements isolate the saving available without changing the database lookup.

## How to interpret the comparison

The standard Ubuntu x86-64 hosted runner built the control and candidate from exact Git archives in two CPython 3.12 environments with the same hash-locked dependencies. Each compiled wheel served its own one-worker Gunicorn process and native two-connection PostgreSQL pool. Database clones shared the same seed, containing 100,000 background alerts and separate east and west fixtures with matching resource names.

A real signed-in Chromium desk selected its target by exact resource, clicked Acknowledge and waited until its own UI displayed the correct resource and committed status. Each arm warmed up both history depths. Eight further matched cases at each depth alternated arm order. The shallow readback contained two history entries including the new ACK. The deep readback contained 100 entries, with approximately 2 KiB of distinct synthetic note text in each pre-existing entry. Chromium emulated 50 ms HTTP latency, 10 Mbit/s downstream and 5 Mbit/s upstream. It used the server's normal compression negotiation. Time to confirmation starts at the browser click event and ends when the confirmation text changes. The separate read timings and transfer sizes come directly from the browser's resource timing entries.

The lab's Server-Timing header records worker CPU from WSGI entry to response headers. It includes JSON generation, application compression and authentication on this single-thread worker. Database server CPU, transport waiting and later socket writes are separate. These eight warmed serial samples on one runner provide neither a load ceiling nor a reliable production tail percentile. Both applications used a local PostgreSQL writer. Cross-site failover and replay-safe receipt handling are outside this measurement.

The integrity checks compare the four projected fields with normal full detail for a stored legacy ID, a NULL timestamp and a NULL status. They exercise a prefix alias, a missing credential, a webhook-only credential and a foreign tenant. Separate cases delete, transfer or reopen the alert after ACK but before the independent GET. A further browser test forwards the action, loses its accepted reply, then verifies the queue recovers without a duplicate submission. SQL checks each target has exactly one ACK history entry from the authenticated operator and all foreign fixtures are byte-for-byte equivalent to their seed.

## Reproduce

The exact harness contains the manual workflow, parameterized browser driver and disposable database setup. On Linux x86-64 with CPython 3.12, PostgreSQL 18, Node, Chrome and the pinned Playwright driver, run from the harness checkout. [Harness and fixture](https://github.com/steliosx/alerta-fastpath/tree/0a37b88c6610b56d5f5f81caff238445e5350e46/bench/operator_readback) · [Runner dependencies and checksums](https://github.com/steliosx/alerta-fastpath/blob/0a37b88c6610b56d5f5f81caff238445e5350e46/.github/workflows/check.yml).

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
bash bench/operator_readback/run.sh /tmp/desk-readback.json
```

| Installed build | Source | Wheel SHA-256 |
|---|---|---|
| Full detail | [ee0a36cf](https://github.com/steliosx/alerta-fastpath/commit/ee0a36cfec03187bd0c9863d9de663c9b92561b7) | `d9dc1b9241d005f9be699f6d127f27a1d26fb2117426369e00ae876a49fe957f` |
| Projected readback | [8eaa4813](https://github.com/steliosx/alerta-fastpath/commit/8eaa4813f596b4e093ffdb2b56ad3e64d90953a4) | `c3c65674a601fe3516edeed50bbfa0f483424cbdc5ea30da591abdd084a6418b` |

The runner used PostgreSQL 18.7 and Chromium 158.0.8127.36. All 24 control and 27 candidate operator tests passed against the installed wheels. The decompressed measurement JSON is 7,610 bytes, SHA-256 `acd93d592404fa0f58e38d285e2a9caca408ea3d913925a7fd5ddcd43399b752`.
