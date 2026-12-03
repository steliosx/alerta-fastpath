# Service desk queue

Set `FASTPATH_OPERATOR_CONSOLE = True` in the Fastpath service configuration and restart the workers. Open `/operator/` under the API's trusted HTTPS origin. The default application continues to serve its existing root. Use an API key or bearer token with `read:alerts` and, for acknowledgements, `write:alerts`. Credentials live in the tab's memory until sign-out or navigation. The console submits them in the Authorization header and uses same-origin assets.

The first screen shows the newest ten matching alerts. Choose an exact field to paste a known resource, event, environment, severity, service, status or receipt ID. A separate picker accepts an original or last-receipt ID prefix. Use the expression field for broader searches. Typing replaces old requests after a 250 ms debounce. The first-page refresh allows one fetch at a time, runs at the configured UI refresh interval with jitter, pauses when the document is hidden, and takes a fresh snapshot on return. Older pages use the signed queue cursor and stay in place until navigation or manual refresh.

Acknowledgement uses the existing action hooks and a separate authenticated detail read. If the response is lost, the desk keeps that alert’s button disabled while it checks the queue. A failed refresh leaves the button disabled. On an older page, select **Refresh** to check again. A fresh read that shows the alert acknowledged keeps the button disabled. A fresh read that shows it open enables the button, but the first request may still commit. Check alert history and confirm the earlier request has finished before retrying when duplicate actions would matter. Each accepted request can add an ACK history entry and run action hooks again. The console never retries a write automatically.

The request-timings panel shows response time, time through the following rendered frame, and the browser's HTTP transfer-size measurement.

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

The extended recovery trial uses the same command with two distinct operator keys for one customer. A second customer has an open alert with the same resource. First the driver drops an acknowledgement before forwarding it, then fails the first refresh. On the earlier console (`f2caa7c`), the button became actionable while the desk still showed stale data. The fixed console kept it disabled until a successful read confirmed the alert was open. The operator then explicitly retried. This time the write committed and the driver dropped the response. While the initiating desk waited for its read, the other desk already showed the alert as acknowledged. Two runs on PostgreSQL 18.6 and Chromium with 1,000 synthetic rows each produced one persisted acknowledgement, one history entry by the initiating operator, and an unchanged foreign-customer alert. [Two-desk recovery result](../bench/results/2026-12-02-two-desk-ack-recovery-laptop.json)

The current `--recovery` harness also buffers a real open-row response before the first action and delivers it after the failed reconciliation. It checks that this older response cannot unlock a retry. It then fails a refresh on an older page and checks that the operator can manually reload the same rows.

Run `.venv/bin/python bench/operator_browser.py --disposable-local --late-commit` to exercise a request that outlives its response. A private PostgreSQL transaction locks one synthetic alert. The driver waits for the original update to block on that lock before returning HTTP 504 to the browser. The desk can now reread the still-open alert. The operator explicitly retries. The harness releases the row only after PostgreSQL reports that both update requests are waiting. SQL checks the final status, both history entries and their actor, and the entire row of the other customer’s matching alert. The test measures the retry hazard for non-idempotent actions.

## When an ACK outlives the browser timeout

A fresh read can still show an alert open while the original ACK waits for a database lock. In a two-desk Chromium trial, the original and an explicit retry both committed after the lock cleared. One alert ended acknowledged with two history entries. A separate trial covered a request dropped before forwarding. After an explicit retry, that alert had one history entry. Stale reads could not unlock retry, and a manual refresh recovered an older page. Operators who see an ambiguous result should check alert history before repeating an action with side effects. [Both browser scenarios and persisted outcomes](../bench/results/2026-12-03-two-desk-ack-cutoffs.json)

## Experimental replay-safe desk acknowledgements

On an isolated PostgreSQL Fastpath deployment using the built-in Alerta alarm model, set both `FASTPATH_OPERATOR_CONSOLE = True` and `FASTPATH_OPERATOR_REPLAY_ACK = True`. Use `PLUGINS = []`, an empty outbound target list and no write-audit receiver. Keep a deployment's existing audit policy when deciding whether this mode fits. Custom routing rules, status callbacks, alarm models or write-audit receivers cause the protected endpoint to refuse the action. The default console continues to use the existing action route.

The protected desk sends `PUT /operator/alerts/<full-alert-id>/ack` with normal write authorization. Its JSON body contains `{"action":"ack"}` and accepts an optional `text` of up to 512 characters. The `Idempotency-Key` header combines the intent creation time in Unix seconds, a period and a random lowercase UUIDv4. The browser saves the intent before sending the first request. Manual retries in the same tab, including after refresh and signing back into the same identity, reuse it. The tab stores an opaque nonce under a digest of the alert ID. Closing the tab, clearing site data or using another credential or tab can start a separate intent. Reconcile the history before retrying from another desk. API clients can carry the same nonce across connections.

The server binds the receipt to the authenticated principal, customer of the authorized alert, canonical alert ID and ACK action. Every call repeats the alert access check. Reusing the nonce with different effective text returns HTTP 409. A matching request while the first writer holds the receipt lock returns HTTP 202 and `actionState=in_progress`. A committed result returns HTTP 200 and `actionState=completed`. The desk then reads the alert's current state separately. A different operator can subsequently change it.

The first short transaction reserves the immutable payload. A second transaction locks its receipt and the exact tenant-qualified alert, runs the built-in status hook and history transition, and marks the receipt complete. A worker crash before that transaction commits rolls the alert and completion back together. A retry can take over the reservation. This covers the application's PostgreSQL writes on one primary history. An asynchronous failover can lose a previously acknowledged transaction. Other action routes, independent user intents and external effects have separate delivery semantics.

The database checks nonce age on every admission. Keys expire 24 hours after issue, with 60 seconds of tolerance for a client clock ahead of the database. An expired retry receives HTTP 410, including after physical deletion. Each new admission deletes up to 16 expired unlocked receipts. An idle database can retain expired digests longer. The ledger stores two SHA-256 digests, expiry and completion state. It stores no credential, alert body, note text or raw nonce. Closing or expiring this experiment does not remove the ledger. Keep site clocks synchronized across failover.

Run the original control and the candidate on the same checkout using the local two-desk setup above.

```sh
.venv/bin/python bench/operator_browser.py --disposable-local --late-commit
.venv/bin/python bench/operator_browser.py --disposable-local --replay-late-commit
```

The candidate holds the target row until a real same-intent retry returns in progress, the altered payload is rejected, and a matching alert in a different tenant stays inaccessible. After release, the driver replays the completed intent. SQL must count one ACK history entry, one completed receipt and one unchanged foreign-tenant decoy. The test exercises a lost gateway response and delayed commit on a single primary.
