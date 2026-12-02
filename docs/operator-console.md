# Service desk queue

Set `FASTPATH_OPERATOR_CONSOLE = True` in the Fastpath service configuration and restart the workers. Open `/operator/` under the API's trusted HTTPS origin. The default application continues to serve its existing root. Use an API key or bearer token with `read:alerts` and, for acknowledgements, `write:alerts`. Credentials live in the tab's memory until sign-out or navigation. The console submits them in the Authorization header and uses same-origin assets.

The first screen shows the newest ten matching alerts. Choose an exact field to paste a known resource, event, environment, severity, service or status, or use a search expression. Typing replaces old requests after a 250 ms debounce. The first-page refresh allows one fetch at a time, runs at the configured UI refresh interval with jitter, pauses when the document is hidden, and takes a fresh snapshot on return. Older pages use the signed queue cursor and stay in place until navigation or manual refresh.

Acknowledgement uses the existing action hooks and a separate authenticated detail read. The inline message reports the current persisted status. A transport failure requests reconciliation; repeated submission always requires an operator action. The request-timings panel shows response time, time through the following rendered frame, and the browser's HTTP transfer-size measurement.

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
