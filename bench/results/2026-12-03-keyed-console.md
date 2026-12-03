# Changing one alert on an open operator console

In the ten-row console, changing one alert previously replaced all ten rows and removed keyboard focus from the ACK button on an unchanged alert. The keyed renderer reused every row and preserved focus in all 240 timed ten-row updates. On the laptop, the median time to apply the change and synchronously lay out the table fell from 1.1–1.2 ms to 0.2–0.3 ms. This comparison covers the client-side work after the data is available. [Product draft](https://github.com/steliosx/alerta-fastpath/pull/60)

| Displayed rows | Previous median per update | Keyed median per update | Previous p95 per update | Keyed p95 per update |
| ---: | ---: | ---: | ---: | ---: |
| 10 (normal desk) | 1.1–1.2 ms | 0.2–0.3 ms | 1.3–1.9 ms | 0.3–0.4 ms |
| 25 (larger test window) | 2.6–2.9 ms | 0.2–0.4 ms | 3.2–12.7 ms | 0.3–0.6 ms |
| 100 (larger test window) | 8.35–9.2 ms | 0.7–1.0 ms | 15.2–17.6 ms | 0.9–1.8 ms |

Each cell gives the range across four fresh Chromium processes per implementation. Each process warmed 12 updates and measured 60 at each size. Two baseline processes ran before two candidate processes; a second pair of runs reversed the order. The 25-row control had one slower visit. Medians and p95s describe a single laptop. The 25- and 100-row stress cases do not change the console’s ten-row page size. The browser clock has finite precision, and compositor paint, WAN latency and SQL are outside these stage timings.

## What was verified in Chromium

The test loaded the production ES module, template and CSS into an isolated headless Chromium 158.0.8127.107 on loopback. It supplied synthetic rows and called the existing snapshot reconciliation and render functions. Each sample changed one visible alert while the ACK button on another alert held real keyboard focus. The test validated text, severity styling, accessible button name, membership and order. It forced layout by reading the table bounds. After the timed updates it reversed the complete order, removed a row, toggled a pending write, changed the target to an ineligible status and signed out. In every candidate run a surviving button kept both its DOM identity and focus after the reversal. Signing out emptied the table. The timings are from instrumentation in the test module. No instrumentation was added to the product.

Separate authenticated runs exercised the same candidate JS through the real optional desk, Gunicorn, PostgreSQL 18.6 and Chromium. Two desks used synthetic identities against 1,000 alerts. Both 0 ms and 50 ms browser-network profiles opened the first ten rows, acknowledged an alert once, saw the change on the colleague's desk, verified search, and issued no periodic refresh from the hidden tab. The recovery trial forced a stale search and ambiguous action. The protected late-commit trial held the original update inside PostgreSQL, received an open read, and then explicitly retried the same intent. Exactly one ACK history remained. The stale-action and customer-transfer controls also passed.

The baseline console source was `f8a02ca1cc5b97fa9f1346b44987a5ef83c7bd0e`; the keyed product commit was `aac45d125f91ed0b6b011a32db1dc37455d6a86d`. The authenticated JSON records identify each tested checkout. Use the browser's actual timing tool on the target laptop for total user-perceived latency. The compact-row and asynchronous badge HTTP experiments address different parts of the refresh.

## Reproduction

The standalone comparison requires Python, Chromium on PATH and two source checkouts, one at each revision above. From this evidence revision run the following commands. Each command starts only a private loopback server and isolated browser profiles, then tears them down.

```sh
python3 bench/keyed_console_chromium/run.py /path/to/control /tmp/control.json
python3 bench/keyed_console_chromium/run.py /path/to/candidate /tmp/candidate.json
python3 bench/keyed_console_chromium/audit.py
```

[Original timing records and authenticated outcomes](2026-12-03-keyed-console/) · [DOM measurement fixture](../keyed_console_chromium/cases.js) · [Driver](../keyed_console_chromium/run.py) · [Offline verifier](../keyed_console_chromium/audit.py)
