# Confirming a desk ACK through planned PostgreSQL promotion

**A 504 followed by a successful read showing the alert still open can precede a committed ACK.** In the PgBouncer cluster the desk sent a single PUT. The promoted writer’s site returned three HTTP 200 responses showing the original open alert. The fourth GET showed the operator’s exact action. The action appeared exactly once on both physical PostgreSQL members after the switch and again after the return switch. In the native cluster a different request returned PUT 200 followed by GET 503. A later GET confirmed that submitted action too. [Both hosted jobs](https://github.com/steliosx/alerta-fastpath/actions/runs/47098410013)

| Cluster and switch | Entitled PUTs | PUT 200 | Exact ACK on immediate GET | Additional exact ACKs on GET retry | Exactly once on both DBs | Unchanged on both DBs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Native A→B | 13 | 6 | 5 | 1 | 6 | 7 |
| Native B→A | 16 | 7 | 7 | 0 | 7 | 9 |
| PgBouncer A→B | 7 | 6 | 6 | 1 | 7 | 0 |
| PgBouncer B→A | 9 | 9 | 9 | 0 | 9 | 0 |
| **Total** | **45** | **28** | **27** | **2** | **29** | **16** |

Each of four deliberately foreign action controls returned 404 to both PUT and GET and kept its seed history. These controls are additional to the 45 entitled targets. The 16 unchanged eligible actions returned one 500 and fifteen 503s. Both clusters also passed the original 564 authenticated pilot list/detail checks apiece with the expected SQL shapes and three replay-fenced intake phases. [Native raw journal](2026-12-03-installed-v2-cutover-native.json.gz) · [PgBouncer raw journal](2026-12-03-installed-v2-cutover-pgbouncer.json.gz)

### Two operator timelines

Times are from initial PUT submission. Both examples involved desk B during A→B. The independent clusters used the same deterministic seed ID.

| Cluster | PUT | Immediate GET | Bounded writer-routed GET confirmation |
| --- | --- | --- | --- |
| Native | HTTP 200 at 0.106 s, served by A-app2 | HTTP 503 at 0.159 s | B-app1 returned 200 with the unique ACK at 7.157 s, on its first retry |
| PgBouncer | HTTP 504 at 10.002 s | B-app1 returned 200/open at 10.016 s | B-app2 returned 200/open at 10.212 s, B-app1 returned 200/open at 10.475 s, then B-app2 returned 200 with the unique ACK at 11.239 s |

The PgBouncer sequence establishes the observed order of responses and eventual physical outcome. The journals do not isolate which component delayed the action. The native delay includes waiting until the fixture completed its switch and began the read-only retry phase. Immediate exact confirmations ranged from 11–121 ms across the native runs and 25 ms–7.76 s across the PgBouncer runs. These are individual observations on different hosts.

## How an operator can verify an uncertain action

Keep the permanent alert ID, original customer scope, action, actor, submission time and operator text. Use a request-unique marker in that text when the workflow permits it. A successful Fastpath action response contains `{"status":"ok"}`. If the PUT or confirming GET fails during a writer change, open the same permanent alert ID through the writer-routed desk. Check that its history includes the expected action, actor, marker and time. A displayed ACK status alone cannot distinguish your action from another operator’s. An initial open status after a timeout can also be provisional, as the PgBouncer timeline shows. If bounded readback still leaves the outcome uncertain, retain it for reconciliation before deciding on any further write. A previously issued sender receipt can be superseded by another duplicate. [Pilot operator guide](https://github.com/steliosx/alerta-fastpath/blob/735fa3a4765604d535e389cfab0b7fb0d5996ca2/docs/desk-pilot-v2.md)

## Method and limits

One hosted runner used native pooling and another used transaction PgBouncer. Each initialized two PostgreSQL data members with asynchronous WAL streaming, three etcd voters, Patroni and two Gunicorn workers per data site behind independent HAProxy ingresses. Local and remote sites were separate processes on one hosted machine with emulated WAN latency. Each cluster performed planned A→B and B→A switchovers. The database was PostgreSQL 16.16 with UTF-8 encoding and libc C locale. Both workers at each site served the same installed v2 wheel. One enabled the first-page and sparse receipt options and the other retained the defaults.

Before promotion the harness read and compared 1,604 physical seed records on both members. All 1,600 possible positive cutover targets belonged to the west customer and had a single seed history entry. Two other west rows and two east rows were designated controls. Each switchover sent a separate west-key PUT and GET to one of the east controls before beginning the transition. Both were required to return 404, and its complete original history had to survive on both members.

During the switch both desks submitted action PUTs to distinct eligible IDs until they each confirmed an action on the new writer or exhausted their bounded observation interval. A client submitted each action exactly once, using its target’s unique `desk-<id>` marker, and immediately read back the same ID through the same desk ingress. Confirmation required the correct tenant, permanent parent, acknowledged state, the original seed entry and exactly one additional history entry matching the action, actor and marker. The offline audit additionally checks that the timestamp on each confirmed HTTP history event agrees with the physical event at the API’s millisecond precision.

After Patroni reported the new writer and asynchronous follower, the fixture repeated only GETs for actions still lacking exact client confirmation. Up to four readers used the original operator's ingress, credentials and permanent ID, with a six-second budget and up to four attempts per ID. A retry success had to include a worker from the promoted site. Elapsed time starts when the PUT was sent, so it includes reaching this verification phase and any queueing plus the read. The bounded client policy is a lab observation, not a change to the application.

After each switch the fixture captured the writer’s WAL position, waited for follower replay through that position and independently opened both physical databases. For every attempt it checked the original seed plus zero or exactly one matching action history effect, actor, marker, tenant and state. Every untargeted row in the 1,604-row population had to preserve its original fields and complete history digest. After sending independent notification receipts and checking full pages and details in the final A phase, it repeated the cumulative physical comparison. Reader results for a confirmed alert were compared to those physical entries, including their times.

The earlier pilot’s PgBouncer PUT-200/GET-500 action still has an unknown individual outcome. These fresh clusters establish only the new actions' outcomes. One hosted machine per layout and two planned switchovers per machine cannot rank the pool modes or measure losses from an abrupt asynchronous failure. [Earlier pilot and limits](https://github.com/steliosx/alerta-fastpath/blob/ce1edce/bench/results/2026-12-03-installed-v2-promotion.md) · [Per-action diagnostic predecessor](https://github.com/steliosx/alerta-fastpath/blob/e26cb3f26b51902be36fa8bb02919be40587fb38/bench/results/2026-12-03-ha-page-diagnostics.md)

## Reproduce

The hosted workflow checks out the exact product, builds and installs one wheel from hash-locked dependencies, validates its SHA-256 and checks the 124 installed application files against its ZIP contents. Each runner creates and shuts down its own disposable cluster. The benchmark automatically chooses ephemeral ports and never points at an existing PostgreSQL service. The harness was `7a161f49ee22f5147399308b222c04a6857481ee` and product source was `bfdeeb817ded5052e2b246566ad5eb8a1aa3f95c`. The verified 214,087-byte pilot wheel has SHA-256 `3f25e70e97e88f47aa4113f71740570a67441f78adc3bec09492fe81e848a0ef`. Calibrated emulated cross-site RTT was 51.90 ms on native and 52.18 ms on PgBouncer. The physical reconciler and its original tests match the earlier diagnostic source byte for byte. [Exact benchmark source](https://github.com/steliosx/alerta-fastpath/tree/7a161f49ee22f5147399308b222c04a6857481ee/bench) · [Hosted workflow](https://github.com/steliosx/alerta-fastpath/blob/7a161f49ee22f5147399308b222c04a6857481ee/.github/workflows/check.yml)

| Gzipped journal | Bytes | SHA-256 |
| --- | ---: | --- |
| Native | 12,373 | `0c23834530a703c0f9aa15d1822364b015bd3a1f58d664718c8fd4a16b243def` |
| PgBouncer | 8,729 | `79bcacf6b4d9cd1e2620b2bf957f48a2622fe21c2bd3e0243ed6ef3cefc01696` |

The independent audit runs from the evidence revision using Python’s standard library.

```sh
python3 bench/audit_installed_pilot_ack_outcomes.py bench/results/2026-12-03-installed-v2-cutover-{native,pgbouncer}.json.gz
```
