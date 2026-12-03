# Operator service with a missing witness and a lost etcd majority

This synthetic case exercises the third-site witness in the [dual-site validation sequence](dual-site.md). Site A initially hosts the writable PostgreSQL member. Site B hosts the asynchronous standby. Each data site also hosts its own etcd voter, HAProxy ingress, desk worker and sender worker. Site C hosts only an etcd voter. Private TCP relays simulate a 50 ms inter-site round trip on a single standard hosted runner. The integrated application is pinned at `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`.

Each run first stops C's etcd process and keeps it offline for 25 seconds, longer than the configured 20-second Patroni lease. It then stops one data-site voter for 43 seconds, without stopping either data site's applications, Patroni process or PostgreSQL member. One fresh cluster loses C then B, and a second loses C then A. The original data-site voter restarts from its original WAL directory. After both desks are working with two voters, the witness returns from its own existing data directory. The fixture neither forces a promotion nor changes membership. Normal asynchronous Patroni and HAProxy settings are held fixed. This is a voter-process outage with a graceful SIGTERM and site links intact. A full site power loss or a network partition has different failure and fencing paths.

Independent samplers make four observations in parallel. Each voter receives a quorum-dependent, linearizable etcd range request. Each Patroni endpoint receives an HTTP `/primary` check. The direct probes use a dedicated, non-administrative PostgreSQL login with permission only on a synthetic canary table. Paired attempts start against both physical members, insert unique tokens, and count a success only after PostgreSQL returns from `COMMIT`. Finally, each HTTP ingress serves a tenant-scoped queue read and a new ACK plus readback. A foreign tenant control is checked before the interruption and after recovery.

Every attempt is timestamped and retained with its result. The final writer must have an asynchronous streaming standby, after which a WAL replay fence precedes comparison of every canary row and every desk action on the two physical members. The offline audit also matches the incremental observations to the complete report, validates the distinct original etcd member identities and derives phase summaries from the individual operations. The direct canaries sample writability at discrete instants. The sampling cannot rule out an interval between attempts. A missing successful quorum response does not determine the status of an unexpired writer lease.

```sh
gh workflow run check.yml --repo steliosx/alerta-fastpath --ref bench/witness-quorum-evidence -f ha_shift=witness-quorum
python bench/audit_witness_quorum.py bench/results/2026-12-03-witness-quorum.json.gz bench/results/2026-12-03-witness-quorum.jsonl.gz
```

## Two hosted observations

Both runs passed. While just the witness was stopped, each data-site pair retained its original two-member majority. In each 25-second window, A accepted all 39 direct commits, B rejected all 39 paired inserts with PostgreSQL's read-only error (`25006`), and both desks completed all 69 ACKs plus readback and all 68 scoped queue requests. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47065218516) · [Summary and both members' rows](../bench/results/2026-12-03-witness-quorum.json.gz) · [Incremental observations](../bench/results/2026-12-03-witness-quorum.jsonl.gz) · [Offline audit](../bench/results/2026-12-03-witness-quorum.audit.json)

| After losing the second voter | C and B voters offline | C and A voters offline |
| --- | ---: | ---: |
| Successful linearizable reads at the sole remaining voter | 0 / 22 | 0 / 22 |
| Last sampled A `/primary` HTTP 200 | 6.02 s | 2.57 s |
| Last successful direct A commit | 6.14 s | 2.67 s |
| First direct A insert refused | 6.79 s | 3.32 s |
| Last confirmed desk ACK at A / B | 5.50 / 5.95 s | 2.66 / 2.48 s |
| Confirmed desk ACKs during the complete 43-second minority window, A / B | 9 / 8 | 4 / 3 |

The clock starts when the second voter process has stopped. A lost majority did not immediately prevent PostgreSQL commits. In the final ten seconds of both minority windows, every direct insert failed with `25006`, 15 at each database. Each desk returned HTTP 503 on all 15 queue reads and all 15 ACK attempts in that same window. In all 308 paired rounds across both runs, at most one direct commit succeeded. This observation is bounded by the roughly 0.65-second probe interval and connection time.

| After starting the data-site voter from its original WAL | B voter restored, C still off | A voter restored, C still off |
| --- | ---: | ---: |
| First direct A commit | 2.31 s | 1.44 s |
| First A `/primary` HTTP 200 | 2.77 s | 1.35 s |
| First scoped queue at A / B | 5.47 / 6.06 s | 5.31 / 4.79 s |
| First confirmed desk ACK at A / B | 5.48 / 6.18 s | 5.33 / 4.91 s |

A resumed writer service in both clusters on WAL timeline 2, after starting on timeline 1. Both desks recovered before C restarted. All three original voter identities returned, the standby replayed the final writer's WAL fence, and both physical members contained every one of the 311 returned operator ACKs and 186 acknowledged direct canary commits. Every other operator target stayed open and the foreign control retained its original tenant and history. No manual switchover or member reconfiguration was needed.

For a service desk, loss of the witness alone and loss of a voting majority warrant different responses. Track a quorum-dependent etcd operation, both data members' ability to commit, and an authenticated action with readback at each ingress. The gap between these observations was several seconds in this trial. It does not establish a fencing deadline, a recovery-time percentile, or zero data loss during a site partition. Only voter processes failed in these two runs.
