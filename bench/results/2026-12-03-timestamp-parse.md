# Test the time boundary before timing an alert search

Use a UTC timestamp with **one to six fractional digits** and a final **Z**. For a boundary on an exact second, use `2025-01-01T00:00:40.000Z`. For microsecond precision, use `2025-01-01T00:00:40.123456Z`. In the full PostgreSQL alert route, `from-date` is exclusive and `to-date` is inclusive. The operator queue uses the inclusive `as-of` parameter. [Full query implementation](https://github.com/steliosx/alerta-fastpath/blob/41e5fb6e1109ac88361d47e9c172af4875eaeeb1/alerta/database/backends/postgres/utils.py) · [Queue cutoff implementation](https://github.com/steliosx/alerta-fastpath/blob/41e5fb6e1109ac88361d47e9c172af4875eaeeb1/alerta/views/queue.py)

| Supplied timestamp | Authenticated full `/alerts?to-date=…` | Authenticated `/alerts/queue?as-of=…` |
| --- | --- | --- |
| `2025-01-01T00:00:40.123Z` or `.123000Z` at the same second | HTTP 200, 39 matches through the requested instant | HTTP 200, exact scoped page with normalized `.123000Z` cutoff |
| `2025-01-01T00:00:40Z`, missing fraction | HTTP 200, 997 matches through request time | HTTP 400, invalid queue cutoff |
| `2025-01-01T00:00:40.1230000Z`, seven fractional digits | HTTP 200, 997 matches through request time | HTTP 400, invalid queue cutoff |
| Parameter omitted | HTTP 200, 997 matches through request time | HTTP 200, current queue page |

Both the original and candidate produced these results. The 1,000-row fixture included one alert exactly at the cutoff, another one microsecond later, two foreign-tenant alerts and a future alert. The valid full page included the boundary alert and excluded its newer neighbor. A valid lower bound of `00:00:12.000000Z` reduced the full count to 27. A fallback page returned different scoped IDs, which is how we detected the silently ignored date. The application still accepted legacy forms such as `2025-1-1t0:0:40.123z`. Use the fixed-width uppercase form in requests and benchmark manifests. [Executable boundary controls](https://github.com/steliosx/alerta-fastpath/blob/c06a1241ef309a14b07fc053e8e797dd0ca7bf18/bench/datetime_parse_trial.py)

## Parser speed and operator latency

The experimental parser recognizes the ordinary ASCII UTC spelling and calls Python's `datetime.fromisoformat` on the part before the trailing Z, preserving the original naive UTC result. Other input shapes, string subclasses and invalid calendar values retain the original parser. A differential test compared return values, types, timezone state and public exception messages for 2,359 cases. [Candidate](https://github.com/steliosx/alerta-fastpath/commit/759faaf4bbdb9424fe8397cf0be392907aae778c) · [Test corpus](https://github.com/steliosx/alerta-fastpath/blob/759faaf4bbdb9424fe8397cf0be392907aae778c/fastpath_tests/test_datetime_parse_trial.py)

| Isolated parser workload | Original | Candidate |
| --- | ---: | ---: |
| Canonical UTC, one to six fractional digits | 6.924 µs | 0.775 µs |
| Accepted legacy spelling | 7.067 µs | 7.363 µs |
| Invalid inputs, caught error included | 5.930 µs | 6.683 µs |

| Authenticated HTTP request | Original median | Candidate median | Median of paired block differences, candidate minus original |
| --- | ---: | ---: | ---: |
| Full ten-alert page with valid `from-date` and `to-date` | 3.3192 ms | 3.2972 ms | −0.0200 ms |
| Ten-alert operator queue with valid `as-of` | 2.4515 ms | 2.4169 ms | −0.0256 ms |

The canonical parsing loop ran **8.94× faster**. The full page improved by **0.022 ms** and the queue by **0.035 ms** in pooled medians. The candidate won 11 of 16 paired blocks for the full page and 13 of 16 for the queue. A deterministic resampling of whole block pairs gave descriptive 95% ranges of −0.0476 to +0.0036 ms and −0.0532 to −0.0043 ms respectively. The host, database and synthetic traffic were shared within this comparison. These numbers support keeping the parser on a benchmark branch. A parser-heavy installation can replay its own input mix and test the effect on real endpoints before adopting it.

The public runner used CPython 3.12.16 and PostgreSQL 16.16 with two installed wheels, a writer-local database and one Gunicorn process per version. The HTTP trial alternated order, warmed each route, and recorded 16 blocks of 32 requests for each wheel and route (2,048 timed responses). Every sample checked IDs, tenant and response fields. The queue's timestamp-signed pagination token was checked for presence and excluded from the body fingerprint. The separate parser trial used eight recorded blocks for each corpus and wheel. Run `python3 bench/audit_datetime_parse_trial.py` to recompute the results from the compressed record. [Hosted comparison](https://github.com/steliosx/alerta-fastpath/actions/runs/47091708836) · [Raw evidence](2026-12-03-timestamp-parse.json.gz)
