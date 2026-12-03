# Python response rendering on a 100,000-alert desk

Large recent-history pages spent measurable time repeatedly resolving the same alert URL prefix and rendering datetime values. Using a request-local prefix for simple alert IDs and Python’s native millisecond formatter for ordinary PostgreSQL timestamps cut median time for 1,000 events by 17–19% across both scopes on three hosted runners. Ten-event pages stayed within 0.1 ms at the median. Tail latency varied enough to warrant a deployment trial before using this change to set an SLO.

| Hosted run | Caller / events | Median ms, existing → candidate | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: |
| [hosted](https://github.com/steliosx/alerta-fastpath/actions/runs/47042302484) | admin/1000 | 39.8 → 32.6 | 56.7 → 64.1 | 63.2 → 137.3 |
| [hosted](https://github.com/steliosx/alerta-fastpath/actions/runs/47042302484) | acme/1000 | 39.9 → 32.6 | 70.6 → 60.8 | 92.3 → 137.0 |
| [reverse](https://github.com/steliosx/alerta-fastpath/actions/runs/47042974514) | admin/1000 | 30.3 → 25.0 | 47.2 → 43.8 | 49.9 → 50.1 |
| [reverse](https://github.com/steliosx/alerta-fastpath/actions/runs/47042974514) | acme/1000 | 30.5 → 25.2 | 50.9 → 46.7 | 58.7 → 63.8 |
| [repeat](https://github.com/steliosx/alerta-fastpath/actions/runs/47042977673) | admin/1000 | 32.3 → 26.2 | 48.2 → 42.1 | 50.2 → 43.4 |
| [repeat](https://github.com/steliosx/alerta-fastpath/actions/runs/47042977673) | acme/1000 | 32.2 → 26.1 | 47.9 → 42.7 | 50.1 → 43.5 |

One noisy runner recorded a regression at p99 in all six shapes. For an administrator reading 1,000 events, p99 rose from 63 to 137 ms on that runner, held around 50 ms in the reversed repeat and fell from 50 to 43 ms in the third trial. With 120 requests per arm per shape, the nearest-rank p99 is the second-slowest sample. Run a longer, mixed-load trial on your worker type if tail latency drives the decision.

The follow-up measures the same 1,000-event pages with both receivers active and records all missed offers. [Sustained operator and sender trial](2026-12-03-sustained-render.md)

## Measurement and correctness

All three public runs installed the integrated Fastpath wheel at `b8bd741adaecc9a5a2874ee0d7c83933a8f73173` and the candidate at `5f786bb0cd919f035605cab291843952f4aef1bd` separately. Both used the same optional indexed query and PostgreSQL 16.16. Each run measured 120 interleaved pairs per size (10, 100 and 1,000 events) and authorization scope (administrator and customer), giving 4,320 measured authenticated HTTP responses in total. Each response passed the database-derived membership, order and complete-body parity checks. The samples contain the source revisions, wheel digests, response sizes and paired elapsed times. This comparison isolates the incremental response change after the database improvements. [Matched stock Alerta comparison](https://github.com/steliosx/alerta-fastpath/blob/9eb4298/bench/results/2026-12-03-stock-indexed-history.md)

In the warmed Python-only fixture, rendering 1,000 synthetic joined records under a request prefix took 19.0 → 13.0, 14.0 → 9.2 and 16.0 → 11.0 ms of process CPU. The first profile went from 1,000 calls to `urljoin` to 52. Custom mount points, URL-sensitive legacy IDs, datetime subclasses, early years and timezone-aware objects retain their reference behavior. The tests cover these separately. A deployment with costly hooks, different JSON providers or a slow network should time its actual endpoints.

## Reproduce

Use the [paired HTTP harness and workflow](https://github.com/steliosx/alerta-fastpath/tree/5d07f4d945b2a3d83d854576500fea47a98f024a) in a disposable Linux environment with PostgreSQL 16, Python 3.12 and the repository’s locked dependencies. Run `bench/history_render_pairs.py` in each worker startup order. Compare identical caller, data and page size on each request. The CPU-only fixture accepts the same two source revisions in `bench/history_cpu_profile.py --before SHA --after SHA`.

- Hosted [HTTP samples](2026-12-03-render-http-hosted.json.gz) and [Python CPU samples](2026-12-03-render-cpu-hosted.json.gz).
- Reverse [HTTP samples](2026-12-03-render-http-reverse.json.gz) and [Python CPU samples](2026-12-03-render-cpu-reverse.json.gz).
- Repeat [HTTP samples](2026-12-03-render-http-repeat.json.gz) and [Python CPU samples](2026-12-03-render-cpu-repeat.json.gz).
