# Internal transition-history reads on installed wheels

On 100-entry histories with distinct leading timestamps and wide parent metadata, returning three rows reduced PostgreSQL DataRow traffic per transition from **390,692 to 11,718 bytes (97.0%)**. On this loopback runner the median Zabbix duplicate moved from 10.31 to 10.02 ms, operator ACK from 20.41 to 20.10 ms and Zabbix recovery from 18.37 to 17.45 ms. Two-row histories sent 650 bytes in both arms. Narrow 100-entry histories also saved 97% of row traffic, while their median full-request times changed by less than 0.1 ms.

Timestamp ties at either boundary require a second query. Each wide tied case transferred 103 rows across the probe and fallback. Compared with the control's single 100-row result, that added approximately 11.7 kB of row data and a database round trip. In the first-boundary tie case the median paired request cost increased by 0.47 ms for a duplicate, 1.35 ms for ACK and 0.95 ms for recovery. An installation with remote PostgreSQL or frequently tied upstream timestamps should measure its own mix. This trial measured neither WAN latency nor field prevalence.

All 20 cases passed checks for state and history parity, tenant isolation and the exact two rows consumed by the state machine. Both installed wheels passed their request-flow unit suite (seven control, eight candidate) and both protocol-observer tests passed. [Hosted qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47047837917) · [Raw measurements](2026-12-03-installed-transition-history.json.gz).

## Measured requests

| Fixture / request | Median ms, control → candidate | p95 ms, control → candidate | Median paired Δ ms | Rows transferred | DataRow bytes |
|---|---:|---:|---:|---|---:|
| shallow / duplicate | 4.39 → 4.39 | 4.91 → 5.04 | -0.02 | 2 → 2 | 650 → 650 |
| shallow / ack | 6.30 → 6.41 | 6.82 → 6.91 | +0.03 | 2 → 2 | 650 → 650 |
| shallow / recovery | 5.36 → 5.39 | 6.28 → 6.01 | +0.05 | 2 → 2 | 650 → 650 |
| deep_narrow / duplicate | 8.10 → 8.05 | 8.72 → 8.52 | -0.35 | 100 → 3 | 32,992 → 987 |
| deep_narrow / ack | 13.45 → 13.54 | 14.73 → 14.86 | +0.12 | 100 → 3 | 32,992 → 987 |
| deep_narrow / recovery | 12.57 → 12.48 | 13.08 → 13.09 | +0.04 | 100 → 3 | 32,992 → 987 |
| deep_wide / duplicate | 10.31 → 10.02 | 10.78 → 10.31 | -0.37 | 100 → 3 | 390,692 → 11,718 |
| deep_wide / ack | 20.41 → 20.10 | 24.22 → 21.00 | -0.25 | 100 → 3 | 390,692 → 11,718 |
| deep_wide / recovery | 18.37 → 17.45 | 19.25 → 18.13 | -0.92 | 100 → 3 | 390,692 → 11,718 |
| tie_first / duplicate | 10.42 → 10.85 | 10.93 → 12.63 | +0.47 | 100 → 3+100 | 390,692 → 402,410 |
| tie_first / ack | 20.01 → 21.38 | 21.36 → 21.98 | +1.35 | 100 → 3+100 | 390,692 → 402,410 |
| tie_first / recovery | 17.60 → 18.68 | 18.28 → 20.15 | +0.95 | 100 → 3+100 | 390,692 → 402,410 |
| tie_second / duplicate | 9.60 → 10.35 | 10.16 → 11.03 | +0.81 | 100 → 3+100 | 390,792 → 402,513 |
| tie_second / ack | 19.41 → 20.39 | 20.77 → 23.31 | +1.09 | 100 → 3+100 | 390,792 → 402,513 |
| tie_second / recovery | 18.06 → 18.79 | 20.42 → 19.70 | +0.78 | 100 → 3+100 | 390,792 → 402,513 |
| tie_null / duplicate | 10.57 → 11.29 | 11.20 → 11.92 | +0.60 | 100 → 3+100 | 390,554 → 402,231 |
| tie_null / ack | 20.13 → 20.83 | 21.42 → 23.59 | +0.83 | 100 → 3+100 | 390,554 → 402,231 |
| tie_null / recovery | 18.21 → 18.25 | 22.59 → 18.61 | -0.09 | 100 → 3+100 | 390,554 → 402,231 |
| legacy_correlated / duplicate | 11.79 → 12.59 | 12.85 → 13.03 | +0.74 | 100 → 3+100 | 340,892 → 351,116 |
| legacy_correlated / ack | 21.50 → 21.87 | 23.05 → 24.35 | +0.15 | 100 → 3+100 | 340,892 → 351,116 |

## What the trial measures

Two CPython 3.12 virtual environments each built and installed one wheel from an exact Git archive with the project's hash-locked dependencies. Each wheel served authenticated requests through its own Gunicorn process and a two-connection native pool. Both used the same private PostgreSQL 18 instance. Each arm started with a separate database cloned from the same 100,000-background-alert fixture. Synthetic east and west tenants deliberately shared resource and event names.

The ordinary request sends a repeat Zabbix event without adding history. The operator request acknowledges the open alert. The recovery request sends the matching normal-severity event and closes the alert. Each sample restores the exact initial east parent. The fixture verifies the response and stored status, duplicate counters, receipt identifiers, ordered history and all stored parent fields. It normalizes generated UUIDs and wall-clock times after checking them. It also verifies a cross-tenant read returns 404 and that every west parent and the additional east correlation parent retain their original contents.

The shallow parent has two entries. The deep parents have 100. The wide fixture adds around 3 KiB of parent attributes and 512 bytes of history text per entry. Three variants tie the first two timestamps, the second and third, or the first two using SQL NULL. The legacy case stores 121 entries on each of two east parents, with the second eligible only through its correlate array. All their timestamps are equal. Each parent's configured slice admits up to 100 entries before the query applies its overall limit. The legacy case measures duplicates and ACKs. Multi-parent severity recovery has a different write target and is outside this comparison.

Each case has one warm-up and 20 measured requests per arm. Starting order alternates within and between cases. The HTTP timer measures a complete response on a fresh loopback connection. It excludes fixture restoration, JSON decoding and durable-state verification. p95 is the nineteenth ordered observation. Each pair uses its own observations in execution order. The sample is small, warmed and serial, on one shared-class hosted runner. It provides no production throughput, sustained load or WAN tail distribution.

A separate untimed pass forwards real PostgreSQL messages over private Unix sockets. For every matching transition-history SELECT it counts DataRow frames and bytes including their protocol headers, counts full server response bytes, verifies each returned tenant and hashes the first two complete row payloads. Both implementations must consume the same two rows, including when ordering by timestamp alone leaves ties unspecified. The raw report includes every HTTP sample, normalized state hashes, history prefixes and query frame counts. It contains no API keys or alert bodies.

## Reproduce

Use the pinned benchmark branch on x86-64 Linux with CPython 3.12, the PostgreSQL 18 tools and a private temporary directory. Running as an unprivileged user, invoke the following in the harness checkout. The command builds two disposable environments, creates a local database and removes its temporary directory on exit. Install the apt package and Python dependencies as described in the manual workflow. [Harness at the measured revision](https://github.com/steliosx/alerta-fastpath/tree/ae333c832cdabb25dc69278037c0605e3e045806/bench/transition_read) · [Manual workflow](https://github.com/steliosx/alerta-fastpath/blob/ae333c832cdabb25dc69278037c0605e3e045806/.github/workflows/check.yml).

```sh
export FASTPATH_PG_BINDIR=/usr/lib/postgresql/18/bin
bash bench/transition_read/run.sh /tmp/transition-read.json
python bench/transition_read/report.py /tmp/transition-read.json
```

| Component | Exact source or version | SHA-256 of installed wheel |
|---|---|---|
| Control | [4277a049](https://github.com/steliosx/alerta-fastpath/commit/4277a04969847153e88880839db7a62089ea5a07) | `ca1c91005fc84b42479f62c22101ad8c82be231505399af02007088f6c081a2b` |
| Candidate | [e9fb41d5](https://github.com/steliosx/alerta-fastpath/commit/e9fb41d5351b93972ed9d6a56172c72c824a650c) | `ead3bfa629580756bebaa7d6804f3d527190b5a37838d0623dbe4dbc112b1d80` |
| Database | PostgreSQL 18.7, Ubuntu 18.7-1.pgdg24.04+5 | — |

The decompressed measurement JSON is 35,379 bytes with SHA-256 `622a96c24de5cc86509314daecde3aa2992f4fe804206779da26c0f68cc0a266`.
