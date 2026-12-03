# Eight-hour service-desk shift on one PostgreSQL writer

The laptop completed 4,032 authenticated HTTP requests over 28,800.0 seconds. Both desks and both sender flows completed every scheduled slot. Direct database reconciliation found exactly one action history on each of 96 acknowledged alerts. Each of the two senders received 240 distinct receipts against one stored alert, with 239 duplicates each. All 120 original fixture alerts retained the expected customer. Cross-customer detail and a read-only action were denied during preflight.

Two customer desks refreshed every 20 seconds, alternating eight-row queue and history pages. The write-enabled desk acknowledged a new alert every five minutes. Every two minutes, ordinary intake and a generic inbound mapping each submitted a new receive ID and read back the stored alert. This is a steady, low-volume shift, useful for finding missed work and connection growth. The capacity and multi-site failover tests have different workloads. This run exercised the earlier candidate and the full alert readback on one local PostgreSQL 18.6 instance.

| Flow | Responses | Median (ms) | p95 (ms) | Maximum (ms) |
| --- | ---: | ---: | ---: | ---: |
| east history | 720 | 38.4 | 56.0 | 90.7 |
| east queue | 720 | 22.0 | 34.6 | 133.0 |
| generic readback | 240 | 21.4 | 33.7 | 40.8 |
| generic submit | 240 | 23.4 | 37.2 | 74.4 |
| ordinary readback | 240 | 22.2 | 40.9 | 76.6 |
| ordinary submit | 240 | 49.7 | 74.9 | 183.3 |
| west ack | 96 | 48.7 | 71.9 | 118.8 |
| west ack readback | 96 | 30.1 | 42.8 | 76.1 |
| west history | 720 | 38.0 | 55.8 | 99.9 |
| west queue | 720 | 21.9 | 34.2 | 101.1 |

The harness observed up to 3 native connections against the four-connection limit. Over 49 samples, the serving worker’s RSS started at 66.6 MiB, ended at 21.6 MiB and reached 68.4 MiB at a sample. RSS includes reclaimable pages. These observations describe this host and request rate. The raw journal preserves the ten-minute windows and kernel-reported high-water marks.

## Reproduction and evidence

The first workload observation was `2026-12-03T03:57:33.050458+00:00` and reconciliation finished at `2026-12-03T11:57:33.567866+00:00`. The measured application and harness source was `ffccf97e28ff854d18e550a6bcf23d79283a02ff`. Install the locked dependencies and use an unprivileged account with local PostgreSQL and PgBouncer available. The harness creates, verifies and cleans up its own database. [Harness at the measured source](https://github.com/steliosx/alerta-fastpath/blob/ffccf97e28ff854d18e550a6bcf23d79283a02ff/bench/operator_shift_soak.py) · [Benchmark setup](../README.md)

```sh
python bench/operator_shift_soak.py --disposable-local --seconds 28800 --desk-seconds 20 \
  --intake-seconds 120 --ack-every 15 --checkpoint-seconds 600 --max-requests 4032 \
  --skip-unchanged-metadata --journal shift.jsonl > shift-summary.json
```

[Summary](2026-12-03-eight-hour-shift.json) · [Compressed journal](2026-12-03-eight-hour-shift.jsonl.gz). SHA-256 of the compressed journal is `fc0f1782fb4e8a55859259e8d1fee5ad3e91274c24d93988bcc4a9cba7c11df4`. The individual request percentiles use samples across the full shift.
