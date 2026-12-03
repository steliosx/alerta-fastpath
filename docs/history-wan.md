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
