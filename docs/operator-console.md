# Service desk queue

Set `FASTPATH_OPERATOR_CONSOLE = True` in the Fastpath service configuration and restart the workers. Open `/operator/` under the API's trusted HTTPS origin. The default application continues to serve its existing root. Use an API key or bearer token with `read:alerts` and, for acknowledgements, `write:alerts`. Credentials live in the tab's memory until sign-out or navigation. The console submits them in the Authorization header and uses same-origin assets.

The first screen shows the newest ten matching alerts. Choose an exact field to paste a known resource, event, environment, severity, service, status or receipt ID. A separate picker accepts an original or last-receipt ID prefix. Use the expression field for broader searches. Typing replaces old requests after a 250 ms debounce. The first-page refresh allows one fetch at a time, runs at the configured UI refresh interval with jitter, pauses when the document is hidden, and takes a fresh snapshot on return. Older pages use the signed queue cursor and stay in place until navigation or manual refresh.

Acknowledgement uses the existing action hooks and a separate authenticated detail read. If the response is lost, the desk keeps that alert’s button disabled while it checks the queue. A failed refresh leaves the button disabled. If a later read shows the alert still open, the operator can retry. If it shows the alert acknowledged, the button stays disabled. The request-timings panel shows response time, time through the following rendered frame, and the browser's HTTP transfer-size measurement.

## How changes reach a second desk

`POST /alerts/queue/changes` accepts the console's filters and a JSON body containing an optional `snapshot` from the previous response. The server reauthorizes and selects the current top ten for every poll. A 200 reply carries the complete current ordered IDs, changed rows, the older-page cursor and a signed snapshot. A 204 means the previous projected rows, ordering, and more-pages flag still match. Expired, malformed, changed-scope or different-filter snapshots produce a complete replacement. An ID missing from the new order means its row left this view, including when another alert displaced it. Intermediate transitions between refreshes belong to alert history. Signed snapshots contain full row fingerprints and a scope fingerprint. Treat them as private response data.

Use the browser's network panel to compare the request body on an unchanged poll with the transferred response bytes on a full queue read. Stateless reconciliation trades a signed request cursor and row hashing for smaller responses when few rows change. Keep `/alerts/queue` available for clients where full pages cost less.

## Run a two-desk browser trial

Install the fork's normal locked environment, PostgreSQL server and client tools, PgBouncer, Node.js, `playwright-core` and Chromium. Set `CHROMIUM_PATH` for a non-default executable and `PLAYWRIGHT_CORE` for a module installed outside Node's normal resolution path. Chromium's process sandbox must work. Run as an unprivileged user in a disposable lab.

```sh
.venv/bin/python bench/operator_browser.py --disposable-local --rows 1000
```

The runner starts a private PostgreSQL cluster and Gunicorn process, opens two Chromium contexts, and checks the first ten rows, unchanged polls, a single acknowledged write and the second desk's membership/state reconciliation. It exercises rapid exact search, a synthetic visibility change, sign-out and credential storage. One case uses loopback without extra latency and the other adds 50 ms in Chromium's network emulator; both apply the stated bandwidth caps. These timings cover HTTP and rendering on one laptop. The JSON includes transfer/body sizes and measured durations. A `--working-tree` smoke uses local edits and marks its result accordingly.

## Compare placement across two data sites

Run `.venv/bin/python bench/site_placement.py --disposable-local` in the same lab environment. For each emulated RTT (10, 50 and 100 ms), the driver compares a remote browser calling an application beside the writer with a browser beside an application making remote PostgreSQL calls. The SQL relay delays bytes in both directions and listens only on loopback. The HTTP path uses Chromium network emulation. Both placements use local physical hardware, fresh database clones, one writer and warmed workers. Each case signs in three fresh browser contexts, records the time to ten visible rows and click-to-confirmed acknowledgement, and verifies the three committed writes through SQL. HTTP and PostgreSQL use local cleartext transports inside this private lab. Site C's witness stays outside the application data path. WAN loss, jitter, TLS termination and Patroni leadership changes need separate exercises.

## Laptop results

At 50 ms emulated browser latency, two independent operator desks showed their first ten alerts in 132 and 133 ms. An acknowledgement reached the initiating desk's committed readback in 177 ms. The other desk showed the change 460 ms after the click. The test used a 700 ms nominal refresh with jitter, 1,000 synthetic rows and one acknowledged write per scenario. The service default is 5 seconds. A hidden tab issued zero refreshes during the 1.05-second observation. The desk performing the rapid-typing test sent only the completed exact search value. [Two-desk Chromium measurements](../bench/results/2026-12-02-operator-browser-laptop.json)

For an unchanged ten-row desk, the signed request body was 617–618 bytes and the response body was empty. At 50 ms, a fresh ten-row queue GET carried 815 compressed response-body bytes. For a 100-row table, gzip carried 3,903 body bytes against 32,599 with identity encoding. First fetch through the next rendered frame took 68 ms with gzip and 99 ms with identity. These are individual observations. Chromium reported socket reuse on two successive HTTP/1.1 fetches. Connection establishment here was loopback TCP, without WAN handshakes or TLS. Test with actual filters, alert sizes, link bandwidth and desk counts before setting a refresh policy. [Transfer sizes and timing](../bench/results/2026-12-02-operator-browser-laptop.json)

Run `.venv/bin/python bench/operator_browser.py --disposable-local --recovery` to exercise response ordering. In Chromium the older search was held at the browser boundary until after the new results appeared. Releasing it left the new results visible. The driver then forwarded one acknowledgement and dropped the response after the server returned success. The desk reported the ambiguous outcome, reconciled the alert as acknowledged through its read route and saw a subsequent unchanged poll. SQL confirmed exactly one acknowledged alert. [Recovery trial](../bench/results/2026-12-02-operator-recovery-laptop.json)
