# Operator ACK with 100,000 alerts

Using the stock PostgreSQL indexes, the opt-in action metadata check reduced a tenant-scoped operator ACK from **62.14 to 31.29 ms median** for a row with one tag and unchanged metadata. Its p95 went from 76.29 to 34.25 ms. The separately indexed sparse check reduced the median to 17.76 ms. For rows with two tags, all three arms took the existing write path. The controls had the lowest fallback median in this run. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47038155664)

| Starting metadata | Treatment | HTTP median ms | HTTP p95 ms | Mean WAL B per ACK | Mean alert SQL buffer accesses per ACK |
| --- | --- | ---: | ---: | ---: | ---: |
| One tag | Legacy, stock indexes | 62.14 | 76.29 | 7,236 | 33,705 |
| One tag | Skip unchanged, stock indexes | 31.29 | 34.25 | 6,408 | 10,127 |
| One tag | Skip unchanged, optional sparse index and lookup | 17.76 | 23.70 | 6,411 | 6,779 |
| Two tags | Legacy, stock indexes | 64.49 | 82.06 | 9,701 | 33,707 |
| Two tags | Skip unchanged, stock indexes | 69.65 | 84.53 | 9,704 | 33,707 |
| Two tags | Skip unchanged, optional sparse index and lookup | 72.87 | 84.20 | 9,707 | 33,707 |

Every eligible legacy ACK performed two tag updates and two attribute updates. Enabling the flag replaced these with two checks. Those checks averaged 3,376 buffer accesses combined with the stock indexes and 28 with the sparse index. The update that writes the actual ACK history still touched about 6,740 buffers in every arm. Each two-tag ACK performed all four metadata writes. Buffer accesses count shared hits and reads from those actual PostgreSQL statements. They include repeated visits to the same page. WAL covers the whole request.

After timing, an independent point probe of the metadata check visited 1,699 buffers with stock indexes and 16 with the sparse index. The legacy tag and attribute update probes each visited about 6,740 buffers. This distinction matters when estimating how much of the remaining latency another lookup change could recover. The optional SQL kept the catalog check for a qualifying deterministic text column. Custom action/status hooks or other metadata requiring normalization retain the original behavior. [Source qualification and method](../ack-http-scale.md)

All 52 selected west alerts, covering the warm-ups and both metadata cases, changed from open to acknowledged with the expected operator, note, severity, value and timeout on exactly one new history entry. The alert's own timeout and prior history stayed intact. The digest for the other 99,948 rows held across all three databases, including 49,974 east alerts. Every successful response returned the same bytes. The 1,000-row pilot passed the same checks. [100k raw samples and plans](2026-12-03-operator-ack-http-hosted-100k.json.gz) · [1k pilot](2026-12-03-operator-ack-http-hosted-1k.json.gz)

The standard GitHub-hosted Ubuntu runner used PostgreSQL 18.7, libc C.UTF-8, the actual `PUT /alert/<id>/action` API, one tenant-scoped operator, one active client and a four-slot native pool. The control product was `1e602402f877838d8a8f3d8476a30a3da9ea5532` and the benchmark revision was `7343d318949ae26d596b6a327e87bb64f57996da`. The 100k comparison used 24 measured matched requests per treatment and metadata case. Its p95 is the 23rd sorted observation. Each treatment shared the same target sequence, with rotating arm order and independent clone databases. This was a warmed single-operator workload with simple built-in hooks and no concurrent ingest. A site's history depth, plugin mix, eligible fraction, cache pressure and cross-site latency can change the result.
