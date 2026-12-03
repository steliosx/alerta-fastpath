# Catch accidental wide searches on the full alert list

An explicit, malformed date on the standard PostgreSQL `GET /alerts` can return a successful wide search. In this 1,000-alert desk, a valid cutoff returned 39 matches and dropping its fractional part silently returned 997. With `FASTPATH_STRICT_ALERT_DATE_FILTERS = True`, the malformed value returned HTTP 400 before PostgreSQL searched alerts. The option defaults to false and applies only to the shipped full-list query builder and timestamp parser. [Operator configuration](../../docs/operator-queue.md#reject-accidental-wide-time-searches-on-the-standard-full-alert-list)

## What the database did

We sent 37 requests through each of seven Gunicorn workers started independently from installed Python wheels. A synthetic JWT allowed one customer to read alerts. Two foreign alerts, including one exactly on the cutoff, tested isolation. A future-dated alert tested the request-time default. After each HTTP request we counted statements touching the alerts table using `pg_stat_statements`. These counts exclude authentication and other metadata queries. An independent read of the physical rows checked the returned IDs, order, totals and distributions. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47095428010) · [Exact fixture](https://github.com/steliosx/alerta-fastpath/blob/3d6ec950ac2fb2367a03631059088f2192840e91/bench/strict_alert_dates.py)

| Full-list profile | Outcome for 17 rejected-input candidates | Alert SQL calls across those requests |
| --- | --- | ---: |
| Baseline wheel, candidate unset, candidate explicitly false | Each returned HTTP 200 on all 17 | 34 per profile |
| Candidate strict | HTTP 400 on all 17 | 0 |
| Candidate strict with coherent first pages | HTTP 400 on all 17 | 0 |

For both lower and upper bounds, the cases included an empty value, whitespace, missing fractional seconds, an invalid calendar date, a seven-digit fraction, repeated identical values and repeated mixed valid/invalid values in both orders. A seventeenth case used a site-specific timestamp spelling. A site query-builder override and a site timestamp-parser override each kept that spelling usable under the opt-in and returned 39 correct matches. Missing credentials returned 401 and a token lacking `read:alerts` returned 403 before an alert search in every profile. The separate count endpoint retained its existing fallback.

The median HTTP duration across the 17 shapes was 3.06 ms with the candidate's option unset and 0.82 ms in strict mode. The responses and their semantics differ. These single observations quantify the cost avoided by rejecting bad input. Valid full-page speed and throughput require a separate repeated timing experiment.

## Full-list precision and queue precision

The parser reads one to six fractional digits. The existing PostgreSQL datetime adapter truncates full-list query bounds to milliseconds before binding them. Both wheels keep the lower bound exclusive and the upper bound inclusive **after truncation**. The compact queue binds its normalized `as-of` string with all six digits. [Full-list datetime adaptation](https://github.com/steliosx/alerta-fastpath/blob/79b60dbaf6b91b4df8c38478391f72e101c93290/alerta/database/backends/postgres/base.py#L224) · [Queue cutoff binding](https://github.com/steliosx/alerta-fastpath/blob/79b60dbaf6b91b4df8c38478391f72e101c93290/alerta/views/queue.py#L74)

Four synthetic alerts in the same second had receipt-time fractions of `.123000`, `.123001`, `.123999` and `.124000`. The physical column retained each microsecond. All seven profiles produced these results.

| Requested filter | Direct SQL with exact supplied bounds | HTTP result |
| --- | --- | --- |
| Full list `(.123000, .123001]` | Node 41 | Empty |
| Full list `(.123999, .124000]` | Node 43 | Nodes 43, 42, 41 |
| Full list through `.123999` | 41 tenant matches | 39 tenant matches |
| Full list through `.124000` | 42 tenant matches | 42 tenant matches |
| Queue `as-of` at `.123001`, `.123999`, `.124000` | Latest eligible nodes 41, 42, 43 respectively | All ten page IDs matched physical truth at each cutoff |

Use aligned millisecond cutoffs for predictable full-list boundaries. A change to full-list microsecond semantics would alter membership for valid existing requests on imported or other high-precision rows. It needs a separate compatibility decision.

## Evidence and replay

The first job stopped on the one-microsecond assertion. A second job kept every response before checking that assertion. It found the same difference in all seven profiles, including the unchanged baseline. Across its 217 requests, the other 210 agreed with the original expectations. The final fixture preserved that failing physical comparison and added the neighboring millisecond and queue controls. All 259 requests agreed with the separately modeled legacy or queue contract. The final hosted unit suite reported 143 cases with nine skipped and 12 additional PostgreSQL query-parser cases. The fixture ran Python 3.12.16 and PostgreSQL 16.16 on a standard Ubuntu runner. [First failing job](https://github.com/steliosx/alerta-fastpath/actions/runs/47093568504) · [Failing evidence collection](https://github.com/steliosx/alerta-fastpath/actions/runs/47094659150) · [Final qualification](https://github.com/steliosx/alerta-fastpath/actions/runs/47095428010)

| Verified input | SHA-256 | Bytes |
| --- | --- | ---: |
| [Initial HTTP evidence](2026-12-03-strict-alert-dates-initial.json.gz) | `ae63e18d702add5da01346a34429e49ee849b0424824ef9e690a8932b0cd3b72` | 3,927 |
| [Expanded HTTP evidence](2026-12-03-strict-alert-dates.json.gz) | `cc0cd5a3981816c19d749d06adbb0191ebc02d8a8dc185e804bd5b44950c3f12` | 4,911 |

The archive records the baseline application at `41e5fb6e1109ac88361d47e9c172af4875eaeeb1`, candidate at `79b60dbaf6b91b4df8c38478391f72e101c93290`, both wheel hashes, HTTP results, membership, per-request SQL counts and timings. Recompute the expected membership from the seed with standard Python.

```sh
python3 bench/audit_strict_alert_dates.py bench/results/2026-12-03-strict-alert-dates-initial.json.gz
python3 bench/audit_strict_alert_dates.py bench/results/2026-12-03-strict-alert-dates.json.gz
```
