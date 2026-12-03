# HAProxy readiness and Fastpath desk latency

**Use the HTTP/1.1 keep-alive readiness request with this Gunicorn 27.0.1 gthread and HAProxy 3.4.7 configuration.** On a hosted runner it reduced writer-local desk p95 from about two seconds to 13–16 ms with the native pool and 33–34 ms with PgBouncer. Remote desks also improved. Both types of pool showed the same direction on a shared laptop. Planned switchover recovery still took seconds.

Two operators at sites A and B each acknowledged a fresh alert, then immediately opened it. Both HTTP responses had to come from the writer's site. Every probe used the real database-backed `/management/gtg` readiness route and required HTTP 200. HAProxy checked Patroni's writer role independently every 500 ms. The two probe configurations differed in the request HAProxy sent to the Gunicorn gthread workers every two seconds.

- **Close** used HAProxy's default HTTP/1.0 health check.
- **Keep-alive** used HTTP/1.1 with an explicit `Connection: keep-alive` header. Each health check still opened its own connection.

## Healthy desks

“Local” means the desk at the current writer's site. “Remote” means the other desk. Each cell is the 95th percentile of 72 completed PUT + GET pairs, drawn from 24 per site in each of three healthy phases with writers A, B and A. The percentile uses nearest rank. Each pooling configuration used separate fresh database members, with a limit of four application connections in total.

### GitHub-hosted runner

| Application pool | Probe | Local p95 | Remote p95 |
| --- | --- | ---: | ---: |
| Native | Close | 2,057–2,071 ms | 3,924–3,986 ms |
| Native | Keep-alive | 13.4–16.2 ms | 117–118 ms |
| PgBouncer | Close | 2,066–2,067 ms | 2,175–3,596 ms |
| PgBouncer | Keep-alive | 32.9–33.5 ms | 137–138 ms |

Each range spans the p95 from two fresh clusters. In eight clusters the two desks completed all 1,152 healthy actions and readbacks. The remote path calibration medians were 51.9–52.5 ms. The native writer-local median changed little (11.1–11.2 ms with close, 10.3–10.6 ms with keep-alive). Looking at the median alone would miss the multi-second stalls operators saw at p95.

The four trials ran sequentially on one standard Ubuntu 24.04 GitHub runner, with close, keep-alive, keep-alive and close in that order. Each probe ran once with each pooling order. Versions were PostgreSQL 16.16, Patroni 3.2.2, etcd 3.4.30, PgBouncer 1.22.0 and HAProxy 3.4.7. GitHub-hosted and laptop runs used the same seven fixture file digests and the same `alerta/` Git tree (`4222a21bb1a08d44c90dfbf673bf974a922071d8`). Compare the two modes inside each machine. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47040056242) · [Exact workflow and runner setup](https://github.com/steliosx/alerta-fastpath/blob/3ec53b6efc6e42b4bbac67f676fd18a89d526ca9/.github/workflows/check.yml)

Individual hosted records, in execution order, are available as gzip-compressed JSON. [Close, native first](2026-12-03-readiness-hosted-close-native-first.json.gz) · [Keep-alive, PgBouncer first](2026-12-03-readiness-hosted-keep-alive-pgbouncer-first.json.gz) · [Keep-alive, native first](2026-12-03-readiness-hosted-keep-alive-native-first.json.gz) · [Close, PgBouncer first](2026-12-03-readiness-hosted-close-pgbouncer-first.json.gz)

### Shared laptop

| Application pool | Probe | Local p95 | Remote p95 | Independent clusters |
| --- | --- | ---: | ---: | ---: |
| Native | Close | 3,115 ms | 3,717 ms | 1 |
| Native | Keep-alive | 360–366 ms | 487–498 ms | 2 |
| PgBouncer | Close | 3,941 ms | 4,122 ms | 1 |
| PgBouncer | Keep-alive | 302–305 ms | 436 ms | 2 |

The laptop used PostgreSQL 18.6, Patroni 4.1.5, three etcd 3.7.2 voters, PgBouncer 1.26.0 and HAProxy 3.4.7. Each remote path injected a 50 ms round trip. The two keep-alive repeats reversed the pool order. Close ran native first. A low-rate operator shift and short search and sender trials overlapped parts of this shared-host experiment. [Close, native first](2026-12-03-readiness-laptop-close-native-first.json.gz) · [Keep-alive, native first](2026-12-03-planned-failover-native-first.json.gz) · [Keep-alive, PgBouncer first](2026-12-03-planned-failover-pgbouncer-first.json.gz)

## Planned switchovers

Recovery starts when the fixture submits a Patroni switchover request. It ends separately for each desk on the first accepted ACK immediately read back from the newly promoted site. The interval includes routing, application availability and both HTTP operations. Two desks observing a single promotion share that event.

| Application pool | Probe | Hosted recovery | Laptop recovery |
| --- | --- | ---: | ---: |
| Native | Close | 2.42–7.74 s | 7.78–9.81 s |
| Native | Keep-alive | 2.39–2.96 s | 2.95–8.18 s |
| PgBouncer | Close | 4.70–11.12 s | 5.70–12.75 s |
| PgBouncer | Keep-alive | 3.32–8.37 s | 4.21–14.46 s |

These are observed ranges across both directions. On the laptop the two PgBouncer ranges overlapped and a keep-alive promotion included the longest recovery. Use a separate recovery objective for planned promotions. Different request durations changed how many attempts each desk could start before recovery, so counts from the switchover loops do not estimate throughput.

At each cutover and after the final phase, the fixture waited for a WAL replay fence and checked every attempted alert on each database member, including actor, tenant, status and unique history entry. A separate tenant's untouched control was also verified. Across the eight hosted clusters the desks made 1,310 attempts, received 1,257 accepted responses and immediately confirmed 1,253 of them. Every accepted action had exactly one matching history entry on both members. All 53 attempts without an accepted response left their alert unchanged. Each writer stayed within the four-backend budget. Across the six laptop clusters all 1,011 accepted actions were present exactly once on both members, and two additional actions committed without an accepted client response.

## Reproduce

Use the dependency and non-root setup in the deployment guide. Validate the HAProxy configuration with its installed binary. Ubuntu's packaged HAProxy 2.8.30 rejected the fixture's `init-state` and `srv_is_up` directives. An earlier hosted attempt stopped during setup before measuring any desks. The completed run checksum-verified and built 3.4.7 and validated the same configuration before starting the trials. [Earlier attempt](https://github.com/steliosx/alerta-fastpath/actions/runs/47039520281)

Match the two-second readiness interval, 500 ms role checks, ten-second per-verb deadline and four-connection application budget. To distinguish desk performance from promotion timing, preserve both desks in all three healthy phases and both switchovers. [Topology and installation](../../docs/dual-site.md#compare-the-two-pool-designs-through-a-controlled-switchover) · [Focused Gunicorn socket-close measurements and fail-closed ingress tests](../../docs/dual-site.md#keep-the-http-readiness-check-and-avoid-gunicorn-close-delays)

```sh
set -eu
# Run from a clean checkout and keep evidence outside it.
out=$(mktemp -d)
for trial in close:native-first keep-alive:pgbouncer-first keep-alive:native-first close:pgbouncer-first; do
  mode=${trial%:*}
  order=${trial#*:}
  python bench/ha_capacity.py --disposable-local --pg-bin "$(pg_config --bindir)" \
    --samples 24 --rtt-ms 50 --app-probe "$mode" --order "$order" > "$out/$mode-$order.json"
done
python bench/audit_ha_readiness.py "$out"/close-*.json "$out"/keep-alive-*.json
```

The audit reads JSON or gzip files from one environment, independently recomputes the p95 from individual requests, recomputes the first successful ACK at the new writer, checks both member ledgers against every attempted ID, and checks the four-backend budget and original source metadata. The raw records retain exact timing, status, serving app and sampled streaming state. These were process-isolated sites sharing one physical host and storage per trial. Validate network loss, bandwidth, VM placement and unplanned primary loss separately.
