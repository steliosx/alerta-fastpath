# Does skipping history serialization improve an already compact ACK readback?

**Keep the integrated four-field readback.** Skipping construction of history response dictionaries saved about a quarter millisecond of worker CPU on the deep synthetic fixture. The browser saw no measurable improvement to confirmation time on the 50 ms link. The shortcut requires compatibility checks for customized serializers and lookup behavior. It still materializes the history in psycopg2 and in the alert model.

| Readback configuration | Worker CPU median, control → candidate | Median paired CPU change | Loopback HTTP median, control → candidate |
|---|---:|---:|---:|
| Built-in, 1 existing entry | 1.125 → 1.108 ms | −0.017 ms | 2.783 → 2.776 ms |
| Built-in, 99 existing entries | 4.554 → 4.314 ms | −0.252 ms | 8.895 → 8.680 ms |
| Custom serializer, 1 entry | 1.128 → 1.130 ms | +0.003 ms | 2.795 → 2.791 ms |
| Custom serializer, 99 entries | 4.663 → 4.613 ms | −0.030 ms | 9.051 → 8.999 ms |
| Custom lookup and return type, 1 entry | 1.094 → 1.087 ms | −0.011 ms | 2.718 → 2.692 ms |
| Custom lookup and return type, 99 entries | 4.698 → 4.678 ms | +0.068 ms | 9.213 → 9.218 ms |

For the built-in deep case the candidate used less worker CPU in 96 of 100 pairs. Raw response bodies matched across both wheels on all 600 pairs. Both customizations derived their output from history and omitted the update timestamp. A credential belonging to the other fixture tenant received HTTP 404 in each configuration. Each installed wheel also served the ordinary browser workflow at 50 ms latency and 10 Mbit/s downstream. With 100 entries after ACK, the median click-to-confirmation was 110.50 ms on the integrated control and 110.85 ms on the candidate, over eight matched cases. The equivalent shallow medians were 110.30 and 111.85 ms. Each lost response reconciled with a single durable ACK. [Hosted qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47051813634) · [Full measurements](2026-12-03-operator-serializer-cpu.json.gz).

## Method and limits

The two PostgreSQL 18.7 databases were cloned from an identical 100,000-background-alert fixture. The direct GET measurements used 100 alternated, warmed, authenticated pairs per configuration. Each case had a fixed, verified target, and the 99-entry histories included around 2 KiB of synthetic text per entry. A WSGI hook measured process CPU from entry through response headers in an otherwise isolated single-threaded worker. Loopback HTTP measured the entire response. Both wheels sent the same four-field payload in both direct and Chromium measurements. Repeated samples quantify this single runner and selected data sizes. A production desk's ACK frequency and history distribution determine the aggregate CPU impact.

The experiment selects four already-loaded attributes only for the exact built-in model, lookup and serializers with stock history entries. Other representations use the original complete serializer. This preserves site-specific redaction and the existing scoped SQL lookup. It avoids sorting and allocating discarded response dictionaries, while the database query and full alert hydration still dominate deep reads. A further substantial gain would require eliminating history transport and decoding without bypassing a site's authorization or representation hooks.

The installed control is `a6de776d6173f978aba4dbc19b61c40fce87549d`, wheel SHA-256 `c3c65674a601fe3516edeed50bbfa0f483424cbdc5ea30da591abdd084a6418b`. The candidate is `020027393d5b872281860fef9d725dfefc82bcd5`, wheel SHA-256 `4f2d946ca417d8e68b94e47c9ee6b5c47d349f7f7678b8d84af9b35c6c9e7d22`. The decompressed sample JSON is 75,242 bytes with SHA-256 `32b7c07770ce4143e77b42d43e816c66b94bd2dc66c8fdf9df29d6caf3282031`. [Reproduction harness](https://github.com/steliosx/alerta-fastpath/tree/02d56f18fdba2dde5a86006a1bf41bcca2e3a81c/bench/operator_readback).
