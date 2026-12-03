# Compact receiver receipts on a constrained sender link

Use `Prefer: return=minimal` when a Zabbix sender or a generic mapper needs the stored alert ID and does not consume the alert representation. A single successful request returns HTTP 201 and identifies the applied preference. Clients can parse the full representation when it is returned. For a bulk submission, use the ordered IDs and the completed-prefix header the receiver already supplies.

## Hosted results

**At 100 history entries, both receivers returned a 62-byte compact body, and both completed about three times as many sequential sends over the constrained identity link.** On that link the full response held 37,006 bytes for the generic mapper and 38,357 bytes for Zabbix. Gzip reduced the full responses to 7,705 and 7,743 bytes. Compression remained unnecessary for the 62-byte JSON response.

| Receiver | History entries | Full → compact body, identity WAN | Full → compact p95, identity WAN | Full → compact p95, gzip WAN |
| --- | ---: | ---: | ---: | ---: |
| Generic | 1 | 1,265 → 62 B | 65.2 → 61.7 ms | 66.6 → 61.4 ms |
| Generic | 100 | 37,006 → 62 B | 226.7 → 63.9 ms | 197.9 → 71.3 ms |
| Zabbix | 1 | 1,329 → 62 B | 90.7 → 103.3 ms | 99.0 → 74.1 ms |
| Zabbix | 100 | 38,357 → 62 B | 230.7 → 112.2 ms | 96.2 → 63.9 ms |

Each p95 is the nearest rank over 48 sequential HTTP requests in the candidate wheel. Bytes are medians. With 100 history entries and identity encoding, the two rounds of generic sends completed **4.79–4.89/s full and 14.70–16.25/s compact**. Zabbix completed **4.67–4.72/s full and 14.47–14.68/s compact**. With gzip enabled those deep rates were 8.95–10.16/s and 13.79–16.24/s for generic, and 10.46–10.66/s and 14.66–16.40/s for Zabbix. Compact responses saved bandwidth even in cases where p95 worsened. On loopback deep Zabbix p95 rose from 18.0 to 33.1 ms; shallow Zabbix also had a slower identity WAN p95. The two rounds expose substantial variation. This dataset supports the option most clearly for constrained links returning long histories.

The control always included the representation, even with the header present. Its deep identity bodies had the same median sizes as the candidate's default. Independent link calibrations measured 53.2 ms / 256.2 KiB/s in the control and 53.0 ms / 255.9 KiB/s in the candidate. Each wheel completed 1,152 measured duplicate sends plus setup and protocol checks. Each produced 1,260 distinct authenticated HTTPS notifications (1,212 east, 48 west including seeds) and 1,152 verified measured write-audit events. The close match in deep full-body throughput across the two wheels gives a baseline for the preference comparison; the control preceded the candidate on the hosted runner. The preference order and workload order were reversed inside each arm.

Anonymous, read-only, unsupported receiver, wrong-method and malformed-payload requests retained their error statuses. A two-item success returned two ordered IDs. A three-item batch stopped at its blackout after one commit, returned HTTP 202 and identified its completed prefix as one. Neither case applied the single-event preference. The corrected wheel ignored an entirely quoted preference, an uppercase value, an unterminated quote, a quoted parameter containing the text and conflicting return preferences. A valid quoted lowercase value opted in. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47044665727) · [Exact workflow](https://github.com/steliosx/alerta-fastpath/blob/b1fe4e9c44a08ff18c7cd7d752a30f00bcb56df8/.github/workflows/check.yml)

The first hosted attempt stopped during calibration before any measured sends. The completed fixture routes both direct and emulated traffic to the same TCP listener. The raw archives contain every measured response size, request time and synthetic callback receipt. [Control JSON gzip](../results/2026-12-03-compact-receipt-control.json.gz) · [Candidate JSON gzip](../results/2026-12-03-compact-receipt-candidate.json.gz) · [Recomputed paired tables](../results/2026-12-03-compact-receipt-comparison.json)

## What the trial measures

Two fresh CPython 3.12 environments install wheels built from the exact pre-feature source `e5bf89d23ec418a22bf03a62b74a9610dc056abe` and the corrected source `b64cd94f6d99857ef6d46bde042545d77d408867`. The driver verifies the installed wheel's digest against pip's record. A separate private PostgreSQL cluster, one two-thread Gunicorn worker and a native two-connection pool serve each arm. Each tenant has a distinct authenticated HTTPS notification sink with a pinned local certificate and bearer token. Fastpath's real blackout plugin and a site write-audit receiver run in each arm.

Every measured request is an authenticated duplicate event. Each group uses a fresh parent per tenant with identical alert identity fields. The alert history has one or 100 distinct seeded entries. The driver records encoded entity-body bytes and wall time from starting the request until the complete body arrives; it parses and validates the reply after timing. This includes the synchronous notification. One sender makes sequential requests with fresh loopback TCP connections, with 24 samples per group in each of two opposite orders. The raw rates divide request count by time spent in those HTTP exchanges, excluding client think time. Body sizes count encoded response body bytes. HTTP headers and transport framing are excluded from that size. Sender HTTP stays on the runner's loopback interface; the independent notification deliveries use HTTPS.

The WAN relay delays each direction by 25 ms and caps the downstream at 256 KiB/s per connection. The fixture measures one-byte and 256-KiB responses on the same worker before admitting an arm. Direct and WAN identity streams and WAN gzip streams use the same application listener. Compression is negotiated with `Accept-Encoding`, and the recorded content encoding identifies when the server actually compressed a response.

After each group, both tenant rows are read independently in PostgreSQL. Every inspected east row must have 24 duplicates, its original history digest and the latest callback receipt. The TLS sink must have exactly one distinct receipt per event in order, each with the correct parent, tenant and duplicate count. The site audit receiver must have 24 corresponding write events. The foreign tenant's full row hash must match its pre-burst hash; its credential must get HTTP 404 for the east parent.

## Reproduce

Use CPython 3.12 and the checked-in dependency hashes on x86-64 Linux. Add PostgreSQL server tools (including development tools for the Python driver) and OpenSSL to PATH. Use a non-root user with a clean checkout containing both application commits. The script builds and installs both wheels and creates temporary private services for the duration of each arm. Provide a new directory for the resulting evidence.

```sh
bash bench/compact_receipts/run.sh /tmp/fastpath-compact-receipts
python bench/compact_receipts/compare.py /tmp/fastpath-compact-receipts/control.json \
  /tmp/fastpath-compact-receipts/candidate.json
```

These results apply to synthetic successful duplicates and the measured response shapes. Requests requiring a full immediate representation may need a follow-up GET if they opt into compact receipts. Run that end-to-end variant with your sender before choosing its response preference. Queueing with concurrent senders, lossy links, TLS between the sender and API, real downstream destinations and independent data sites need separate measurements.
