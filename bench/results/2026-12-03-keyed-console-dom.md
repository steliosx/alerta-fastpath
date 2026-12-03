# Updating one operator queue row

When a refresh changes one displayed alert, the keyed console keeps the other alerts’ existing table rows and buttons. In Chromium 158 on Omarchy, 100 consecutive updates to one alert changed 100 cells and replaced zero rows. The control rebuilt every row on each update. Keyboard focus stayed on the same eligible button, including when its row moved. [Draft #60](https://github.com/steliosx/alerta-fastpath/pull/60) · [Raw observations](2026-12-03-keyed-console-dom.json)

| Visible alerts | One-alert updates | Rows removed and rebuilt by control | Rows removed and rebuilt by candidate | Candidate row buttons retained |
| ---: | ---: | ---: | ---: | ---: |
| 25 | 100 | 2,500 | 0 | 25 |
| 100 | 100 | 10,000 | 0 | 100 |

The trial used a fresh temporary Chromium profile for each arm. An ordinary ES module loaded each revision’s complete console script together with the same test driver. MutationObserver recorded changes on the connected table. The control's detached cell construction appears in the observed row replacements. The candidate's entire table stayed attached, so its 100 text updates appear directly as cell mutations. An unchanged render produced zero observed table mutations on the candidate. The row counts intentionally exceed the console's ordinary ten-alert page to test scaling. These observations quantify DOM work. They provide no latency estimate for the API, network or screen reader.

The trial checked actual ID order, removal and arrival, accessible ACK names after renaming, severity styling, disabled state and parity of visible fields. An invalid duplicated ID in the order list was rejected before changing the display. With synthetic network responses, a pending PUT and an ambiguous 503 both prevented duplicate submissions. A current 204 refresh cleared the hold. Signing out removed all rows and a late response from the previous session could neither restore them nor issue a readback. Both versions passed these action tests.

The control was `f8a02ca1cc5b97fa9f1346b44987a5ef83c7bd0e`, the product candidate was `aac45d125f91ed0b6b011a32db1dc37455d6a86d`, and the captured fixture revision was `d52de006cc044cd3368ae26ec980c47fbec3bd8e`. The raw record includes SHA-256 for each script supplied to Chromium. Run from the checkout root with Node.js and Chromium. The fixture starts an ephemeral loopback server and removes both temporary browser profiles at exit.

```sh
node bench/keyed_console_dom.cjs
```

Set `CHROME` to the installed Chromium executable if it is not named `chromium`. [Exact regression source](https://github.com/steliosx/alerta-fastpath/blob/d52de006cc044cd3368ae26ec980c47fbec3bd8e/bench/keyed_console_dom.cjs)
