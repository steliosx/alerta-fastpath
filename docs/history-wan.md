# Reading alert history over a 50 ms WAN

An operator in another site can spend time waiting for PostgreSQL and Python to build a response, waiting for a fresh connection, and receiving the history entries. This trial times the authenticated `GET /alerts/history` endpoint with the application and its PostgreSQL writer on the same host. It compares the imported Alerta 9.1.0 server with the integrated Fastpath application, using the same locked Python dependencies, Gunicorn worker, database and authorized customer. [Stock application](https://github.com/steliosx/alerta-fastpath/tree/ed6795f5515b4aee264535214e05400fa332f0e1) · [Integrated application](https://github.com/steliosx/alerta-fastpath/tree/b8bd741adaecc9a5a2874ee0d7c83933a8f73173)

## Reproduce the comparison

On a temporary standard GitHub-hosted Ubuntu runner, invoke the existing manual workflow and select `history_wan=true`. The experiment creates a private writer network namespace and a separate client namespace with a single virtual Ethernet link. Each end adds 25 ms of one-way delay and caps the egress rate at 10 Mbit/s. The runner disables segmentation and aggregation offload on that pair. Both namespaces lack a default route. Two unprivileged applications use a private PostgreSQL Unix socket at the writer. The coordinator removes both namespaces after the run.

```sh
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/history-wan-http -f history_wan=true
```

Each application uses a single Gunicorn gthread worker with two threads. One client issues one request at a time. Native PostgreSQL pooling and the opt-in indexed broad-history schema are disabled. Both deployments use the same synthetic public base URL so generated links match across source arms.

Each of the 1,000- and 100,000-alert experiments calibrates the link with twelve ICMP round trips and three 4 MiB HTTP downloads. The bulk probe checks an independently generated hash and measures goodput after the first received byte. Its acceptance ranges are 45–65 ms median RTT and 8–10.5 Mbit/s median downstream goodput. The app workload serves the same customer's ten- and 1,000-entry pages using ordinary authenticated requests. The client explicitly negotiates identity or gzip with the application's installed Flask-Compress middleware. An application-body hash and the expected SQL order check every entry. Anonymous requests must fail, and the fixture contains another customer’s alerts.

Each cell contains 30 sequential warm requests. Cases rotate within each round. A fresh request opens a new TCP connection inside its timer. A reused request must retain the same TCP socket throughout the trial. End-to-end time starts immediately before issuing the request and ends after the client consumes the encoded body. The raw evidence also records the time to response headers and the subsequent body-read interval. The p95 is the nearest-rank observation. The transferred byte count includes the encoded HTTP entity and excludes HTTP headers and lower protocol layers.

The lab uses only synthetic data over isolated plaintext HTTP/1.1. Production TLS, DNS, concurrent users, retransmissions, shared WAN contention and database failover require separate measurements. Compare privacy and caching headers in the raw reports when evaluating an actual deployment. An authenticated history can contain sensitive alert text. Preserve tenant authorization and private response handling throughout the deployed path.

## Hosted measurements

The 1,000-alert database held 142 alerts for this customer. Median RTT was 50.20 ms and calibrated downstream HTTP goodput was 9.57 Mbit/s. Each cell gives median / p95 end-to-end milliseconds from 30 requests.

| Source | Entries | Fresh identity | Fresh gzip | Reused identity | Reused gzip |
| --- | ---: | ---: | ---: | ---: | ---: |
| Alerta 9.1.0 | 10 | 115.1 / 116.0 | 111.5 / 112.6 | 64.2 / 65.7 | 60.9 / 61.9 |
| Alerta 9.1.0 | 1,000 | 912.1 / 928.7 | 527.1 / 545.0 | 862.4 / 882.2 | 445.0 / 486.0 |
| Integrated Fastpath | 10 | 112.2 / 112.9 | 108.3 / 109.7 | 61.5 / 62.1 | 58.3 / 59.0 |
| Integrated Fastpath | 1,000 | 565.6 / 582.1 | 181.8 / 195.4 | 516.5 / 533.2 | 92.0 / 129.9 |

[Raw samples, headers timing, byte counts, hashes and calibration](../bench/results/2026-12-03-wan-history-1000.json)

The 100,000-alert database held 14,139 alerts for this customer. Median RTT was 50.20 ms and calibrated downstream HTTP goodput was 9.57 Mbit/s. Each cell gives median / p95 end-to-end milliseconds from 30 requests.

| Source | Entries | Fresh identity | Fresh gzip | Reused identity | Reused gzip |
| --- | ---: | ---: | ---: | ---: | ---: |
| Alerta 9.1.0 | 10 | 204.8 / 205.9 | 201.4 / 202.5 | 153.8 / 155.5 | 150.2 / 151.6 |
| Alerta 9.1.0 | 1,000 | 1034.4 / 1053.9 | 645.2 / 665.5 | 988.4 / 1007.7 | 592.9 / 614.0 |
| Integrated Fastpath | 10 | 196.8 / 198.2 | 193.3 / 194.7 | 145.9 / 147.8 | 142.2 / 143.8 |
| Integrated Fastpath | 1,000 | 671.8 / 686.9 | 282.4 / 298.6 | 621.8 / 638.3 | 229.8 / 248.1 |

[Raw samples, headers timing, byte counts, hashes and calibration](../bench/results/2026-12-03-wan-history-100000.json)

At 100,000 alerts, the ten-entry page transferred 4,476 bytes with identity and 486 with gzip. A persistent connection saved 51.1 ms on the integrated application, while enabling gzip on the persistent connection saved 3.6 ms. For frequent short refreshes, check that the deployed client and proxy reuse the connection.

The 1,000-entry page transferred 443,716 bytes with identity and 14,207 with gzip. On a reused connection, gzip saved 395.5 ms on stock and 392.0 ms on Fastpath. Both built-in encoders produced the same entity size and both decoded to identical JSON. Gzip was already available to stock Alerta in the locked dependency environment. Fastpath also reduced the time to response headers. That interval includes the request crossing the link, authentication, database selection, serialization, compression when selected and response headers returning.

The synthetic history repeats common labels and short descriptions. Measure encoded sizes with representative custom fields and prose before applying its compression ratio. The Fastpath responses carried `Cache-Control: private, no-store`; the stock response in this configuration omitted `Cache-Control`. Both gzip responses carried `Vary: Accept-Encoding`. The experiment used no HTTP cache. [Counterbalanced hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47043374139) · [Preliminary hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47042907509)
