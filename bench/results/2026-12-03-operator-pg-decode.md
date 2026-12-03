# Where a compact operator readback spends its time

Fetching 99 history entries with roughly 2 KiB of text each took 2.62 ms of Python CPU just to typecast one PostgreSQL result row. Constructing the alert model then took 0.16 ms and serializing it took 0.18 ms. Both workers served the same four-field HTTP body. Operators with short histories saw little benefit from reading fewer database fields.

## Fixture and results

Two wheel installations used Fastpath commit `a6de776d6173f978aba4dbc19b61c40fce87549d` and had the same SHA-256, `c3c65674a601fe3516edeed50bbfa0f483424cbdc5ea30da591abdd084a6418b`. A private PostgreSQL 18.7 instance held 100,000 background alerts and independent copies of the test data. Each arm used a real authenticated single-thread Gunicorn worker with its own writer pool. A fixture hook in one worker supplied four SQL columns for the stock exact-ID readback. Every timed request verified which path ran. This measures a possible upper bound for narrowing the database read. It does not qualify a change to a site’s lookup, serializer or imported-row validation.

| Readback before the ACK, 100 paired warm requests per depth | Full SQL row | Four SQL columns |
| --- | ---: | ---: |
| 1 history row, median HTTP worker CPU | 0.870 ms | 0.900 ms |
| 1 row, median loopback response | 2.580 ms | 2.695 ms |
| 99 history rows, median HTTP worker CPU | 3.931 ms | 0.764 ms |
| 99 rows, median loopback response | 7.509 ms | 2.453 ms |

The deep fixture saved a median 3.182 ms of worker CPU within a pair. All 100 deep pairs favored the narrow SQL. The authorized response matched byte for byte, including the 150-byte deep HTTP body. In eight additional deep browser pairs, the confirmed ACK median was 108.9 ms with full SQL and 109.4 ms with four columns at an emulated 50 ms and 10 Mbit/s download. Deep readback CPU there fell from 4.389 to 0.995 ms. Both arms persisted exactly one scoped ACK per action. The test checked a lost reply, a foreign tenant, deletion, transfer, reopening and legacy IDs.

## PostgreSQL and Python breakdown

The following medians come from 100 warm repetitions per query mode in rotating order on a Unix socket. DataRow counts include the PostgreSQL frame and exclude row descriptions. The complete backend response includes descriptions and protocol overhead.

| Deep query | DataRow bytes | Complete backend bytes | Query execute wall | fetchone CPU | Model build or JSON decode CPU |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full row, native composite history | 215,972 | 216,775 | 1.931 ms | 2.622 ms | 0.165 ms |
| Same full row, raw history text | 215,972 | 216,775 | 1.945 ms | 0.038 ms | — |
| Four desk fields plus history as JSON text | 224,808 | 224,964 | 0.994 ms | 0.017 ms | 0.437 ms |
| Four desk fields | 74 | 204 | 0.105 ms | 0.006 ms | — |

A single separate PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, SERIALIZE TEXT)` reported 1.746 ms serializing the deep full row and 29 shared buffer hits during serialization. For the four fields it reported 0.001 ms and zero serialization buffer hits. Converting history to JSON moves work into the SELECT expression. Its serialization-stage figure alone omits that computation. The JSON measurement ends with dictionaries. A full product replacement would also need to reconstruct the same typed values, handle NULL and dimensionality, and honor custom casters and serializers.

To repeat, run the manual workflow from the pinned benchmark checkout on a disposable runner, or set the local PostgreSQL 18, Playwright and Chromium paths used by that workflow and invoke `bash bench/operator_readback/run.sh /tmp/operator-readback.json`. The trial uses synthetic tenants, warmed fixture pages, one Python worker per arm and one runner. It measures reader CPU and transport under that workload. A saturated site should measure concurrency and its own history widths.

[Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47053292927) · [Exact fixture](https://github.com/steliosx/alerta-fastpath/tree/88d4b250c52b09996abafb7acde3292df25b49c0/bench/operator_readback) · [Raw timings and PostgreSQL plans](2026-12-03-operator-pg-decode.json.gz)
