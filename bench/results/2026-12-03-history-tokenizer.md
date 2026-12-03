# Faster decoding of wide PostgreSQL alert histories

An optional Fastpath history decoder reduced median worker CPU on authenticated full alert reads by 16% for plain wide text, 55% for wide text containing punctuation or escapes, and 33% for JSON-like sender text. These were 99-entry histories. The original decoder is preferable for installations dominated by short histories or short fields. On the 50 ms emulated link the time from clicking ACK to seeing confirmation was similar in both arms.

## Stock full alert response

Each row below contains 40 alternating pairs on warm clones. Both workers shared one logical CPU. Every complete HTTP response body matched byte for byte. The p95 is the nearest-rank observation among 40 requests per arm.

| Embedded history | Median worker CPU, stock → optional | Median loopback HTTP, stock → optional | Loopback p95, stock → optional |
| --- | ---: | ---: | ---: |
| One short entry | 0.76 → 0.78 ms | 1.91 → 1.96 ms | 2.85 → 2.84 ms |
| 99 entries, NULL or empty text | 2.19 → 2.21 ms | 3.48 → 3.52 ms | 3.77 → 3.93 ms |
| 99 entries, plain wide text | 3.76 → 3.16 ms | 6.49 → 5.87 ms | 6.55 → 5.94 ms |
| 99 entries, text with a comma and parentheses | 7.44 → 3.35 ms | 9.95 → 5.79 ms | 10.17 → 5.98 ms |
| 99 entries, text with backslash and quoted material | 7.52 → 3.37 ms | 10.22 → 5.82 ms | 10.55 → 6.08 ms |
| 99 entries, repeated JSON-like text | 13.27 → 8.93 ms | 16.22 → 11.91 ms | 16.88 → 12.34 ms |

All 40 paired full reads used less worker CPU for each of the four wide shapes. The first three wide inputs contained 2 KiB of synthetic text per item. The JSON-like input repeated 64 monitoring fragments. For the compact desk GET, 100 paired reads per shape measured median paired CPU savings of 19%, 60%, 60% and 34% respectively. Typical paired CPU overhead for compact reads with short fields was 0.015–0.034 ms on the stock application. A site serializer that reads history to redact the resource, and a site lookup returning its own detail object, yielded matching authorized output in all six shapes.

The 50 ms / 10 Mbit/s browser trial measured eight paired deep ACKs. Median readback worker CPU decreased from 3.48 to 2.94 ms and action CPU from 11.67 to 9.16 ms. Median click-to-confirmation was 108.8 and 110.5 ms respectively. Both arms persisted exactly one ACK per tested action. The test dropped one committed response and observed the ACK through an independent read. Foreign-tenant and transferred alerts returned 404. Deleted, reopened and legacy rows also matched expectations.

## Scope and reproduction

The optional decoder changes tokenization of a PostgreSQL composite record after the row has reached the worker. It keeps the existing query, visibility rules, authorized lookup, Python model, serializer, PostgreSQL array decoder, per-column type casts, result class and arity check. It delegates records shorter than 256 characters to psycopg. The Python configuration flag is `FASTPATH_HISTORY_TOKENIZER = True` and takes effect on worker restart. Remove it and restart to restore the stock decoder.

The fixture used an Ubuntu standard hosted runner, a private PostgreSQL 18.7 instance, 100,000 background alerts and synthetic customer-scoped API keys. It verified 338 server-generated records with NULLs, empty text, quotes, commas, backslashes, Unicode, timestamps and integers, plus nullable array members and two-dimensional arrays. Both arms raised the existing psycopg DataError for the separate shifted lower-bound array fixture. The ordered digests of the recognized values and their Python types matched. The two arms checked their actual caster at worker startup. The experiment used sequential requests and warmed data. It did not measure saturated throughput, production rates or cross-site failover.

| Installed input | Source revision | Wheel SHA-256 |
| --- | --- | --- |
| Control | `5564b3a6aa0e9b9df4d1ded22751e23697374c6f` | `c3c65674a601fe3516edeed50bbfa0f483424cbdc5ea30da591abdd084a6418b` |
| Optional decoder | `836ee921134cad1588823c50aaf7a3076bced33b` | `b500895a9848d573b0c1eed41b95471b381ed08897b9d0390e78b0804a381c83` |

Run the pinned manual workflow on a disposable standard runner, or follow its environment setup and run `bash bench/operator_readback/run.sh /tmp/operator-history.json`. Use a representative mix of history depths and escaped sender text, compare complete results across arms, and repeat with site-owned customizations. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47055950343) · [Exact fixture](https://github.com/steliosx/alerta-fastpath/tree/4665d92c6b87846dda6dffbe2d1d13d53b6aa0b5/bench/operator_readback) · [Raw final measurements](2026-12-03-history-tokenizer.json.gz)

An earlier variant delegated quoted commas and escapes to psycopg. It saved about 21% CPU on ordinary wide records and added 6% in one quoted-text block. The next variant handled quoted data but showed a 0.17 ms shallow penalty in the stock-first block. The final run restored the stock parser on short records and added same-CPU placement and warmups. Compare absolute times within each run. [First variant](2026-12-03-history-tokenizer-first.json.gz) · [Second variant](2026-12-03-history-tokenizer-quoted.json.gz) · [PostgreSQL row and driver breakdown](https://github.com/steliosx/alerta-fastpath/blob/a6f3a3e580d2d074d21224b3fbb2a18a889768e9/bench/results/2026-12-03-operator-pg-decode.md)
