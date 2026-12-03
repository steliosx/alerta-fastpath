# Pilot Fastpath on a copy of an Alerta desk

Use this revision to evaluate the Python application with the existing Alerta routes, the optional slim operator desk and the supported Zabbix, generic inbound and outbound webhook paths. It includes the single- and multi-customer queue work, index-gated filtered queues, full public counts, native pooling and the compatibility fix for existing PostgreSQL backend subclasses. The native pool and the new SQL options have separate switches. Start with the service's current behavior and choose changes from a measured bottleneck.

## Start from the tested revision

On Linux x86-64, with CPython 3.12, PostgreSQL development headers and a disposable database, clone the public repository and check out the tested revision. This is a review candidate. If the application must stay on an upstream wheel, start with the stock Alerta tuning and measurement recipes. [Alerta operator guide](https://github.com/steliosx/alrust/blob/main/docs/performance/alerta-operator-guide.md) · [Measure your own Alerta](https://github.com/steliosx/alrust/blob/main/docs/performance/measure-your-own-alerta.md)

```sh
git clone https://github.com/steliosx/alerta-fastpath.git
cd alerta-fastpath
git switch --detach 513c568e6a8be4a900ea43c84ba3e587772387fe
python3.12 -m venv .venv
. .venv/bin/activate
bash scripts/install-locked.sh
python -m unittest discover -s fastpath_tests -v
python -m unittest tests.test_queryparser.PostgresQueryTestCase
```

Before serving your data, replay your installed Python hooks, scopes and alarm model on the copy. Use the documented factory and site configuration, including the database, strong secret and authentication settings. [Startup guide](run.md) · [Example of replaying site hooks](https://github.com/steliosx/alerta-fastpath/tree/4b181bba99ce2a8e2899daf378b0b68b65d9659d/bench/site_hooks)

## Compare the current service first

If site plugins require upstream Alerta, measure the proportion of alerts that are open before changing the application. With 235 open alerts among 100,135, one 16 KiB PostgreSQL index reduced the administrator's full open-page median from 122.30 to 7.22 ms on the official Python wheel. When 25% were open, the administrator's timing stayed around 121 ms. Status changes generated 34–35% more WAL in these fixtures. [Upstream-only recipe and tradeoffs](https://github.com/steliosx/alerta-fastpath/blob/d859c0fc6bd914abfbcb6c4c9cb6d6382892ac13/bench/results/2026-12-03-upstream-open-customer.md)

For an exact API comparison, replay the same full pages, ACKs, reads and duplicate sends. At 160 scheduled tasks/s, indexed upstream with direct PostgreSQL admitted 53.4%, compared with 99.96% on the native Fastpath pilot at the same 2×4 Gunicorn worker budget. Transaction PgBouncer reduced upstream's new backend sessions from roughly 2,650 to 10 per trial while admitting 43.7%. These are short, single-primary measurements. For async HA, also measure the interval when neither desk can confirm an ACK and reconcile the rows on both physical members. [Same-route workload, raw samples and audit](https://github.com/steliosx/alerta-fastpath/blob/84255f640a1cc805c3116376dc02ef69ad93924d/bench/results/2026-12-03-stock-desk-pilot.md) · [Three-hour HA evidence and teardown result](https://github.com/steliosx/alerta-fastpath/blob/02c0c9bbd192a3bbdaa4bd4f33d26624c08a4343/docs/three-hour-ha-shift.md)

## Pick a first measurement

| What the desk needs | First comparison | Verify before keeping the change |
| --- | --- | --- |
| Keep a client's full `/alerts` response and both counts | On a disposable copy, compare current indexes with a tenant count index on `(customer,status,severity) INCLUDE (last_receive_time)`. If sorting by recent receipt, also measure a separate receipt-time ordering index. Use the existing SQL for this first comparison. | Compare the administrator and the smallest and largest tenants immediately after updates. Measure sender WAL and foreground ACK p95. [Full list trial](../bench/results/2026-12-03-exact-counts.md) |
| Spend less time counting broad, low-cardinality queues | Set `FASTPATH_PAIRED_COUNTS = True` in the Python site configuration for one arm. Leave the database, workers and clients matched. | Verify both distributions, total and full page. Measure ACK tail latency when the database can start parallel workers. Imported label combinations may favor the original query. [Scoped counts](operator-queue.md#exact-counts-for-existing-clients) |
| A desk needs the first ten matching alerts, with live, tenant-scoped pagination | Try `/alerts/queue`. Compare per-customer receipt indexes and choose status and severity independently using `FASTPATH_FILTERED_QUEUE_FIELDS`. The startup check admits only compatible available indexes. | Compare returned IDs after a customer transfer, status change and deletion while a cursor is open. Measure the extra indexes on incoming duplicates. [Filtered trial](../bench/results/2026-12-03-filtered-queue-admission.md) |
| Keep a native connection budget during a site routing change | Compare native pooling and transaction PgBouncer with the same total PostgreSQL capacity. Include all application workers in all four app instances when budgeting. | Size for one busy instance as well as balanced traffic. Confirm writes and readbacks at both sites across promotion. [Worker and site budgets](shift-performance.md#worker-and-database-budgets) |
| Thousands of duplicated notifications target one parent alert | Measure with distinct event IDs and the same parent. Keep operator ACKs in the workload. On a four-CPU test, four workers with two threads each beat one with eight threads at the same database budget. | Reconcile every receipt and existing ACK. Verify final recovery, per-key authorization and other tenants' state. [Generic and Zabbix results](https://github.com/steliosx/alerta-fastpath/blob/0302a9a56ee3d4ef3b638855c98934f5cb4f1fa4/bench/results/2026-12-03-receiver-contention.md) |

## Reproduce the combined check

With the locked environment active, PostgreSQL server tools and PgBouncer installed, run the command below from the checked-out revision. The driver builds an installed wheel, creates temporary databases and starts private loopback Gunicorn workers. It uses its own synthetic credentials. Set `FASTPATH_PG_BINDIR` if the local PostgreSQL server binaries are outside the path returned by `pg_config --bindir`.

```sh
python -I bench/qualify_desk_pilot.py --disposable-local --rows 10000 > desk-pilot.json
```

The hosted run used PostgreSQL 16.16. Across five fresh 10,000-alert clones the public list and count routes returned exact totals in all 300 checks before and after row changes. Each configuration served tenant, joint, empty and admin desks. Forty live changes tested transfer, changed fields, a cutoff change and deletion across signed cursor continuations. All 120 sender receipts matched persisted parents. PostgreSQL recorded 60 ordinary count statements with the options off and 60 paired statements per configuration with the option on. A missing index selected the existing queue query. Adding the matching status index admitted that field, and dropping the options while retaining the indexes restored the ordinary statements.

On the same application revision, 138 tests were discovered with nine skipped. The installed PostgreSQL smoke, 12 inherited parser tests and three physical pool/promotion tests passed. Nine separate 100,000-alert desk trials reconciled 45 ACKs and 1,440 background duplicates. The reserved worker's ACK/readback median was 10.8–12.6 ms across three runs, against 25.5–28.3 ms on the legacy desk. The essential receiver trial delivered 303 notifications on four TLS connections. The invalid batch wrote zero alerts, the partial batch committed one, and zero messages crossed customer boundaries. The emulated four-application, three-site topology and the sustained laptop shift have their own workloads and source revisions. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47068007085) · [Startup and upgrade evidence](../bench/results/2026-12-03-integrated-pilot-upgrade.json) · [Desk samples](../bench/results/2026-12-03-integrated-pilot-desk.json) · [Receiver samples](../bench/results/2026-12-03-integrated-pilot-receivers.json)

Keep feature trials reversible. Clear the option and restart the application workers to return to the ordinary query while retaining the indexes. Review other consumers and their plans before removing an index. A site-owned Python subclass that implements the original one-argument queue-index check keeps that hook. The separately admitted status and severity indexes use the built-in PostgreSQL catalog check. [Compatibility fix and regression test](https://github.com/steliosx/alerta-fastpath/commit/68f4454625b0c2c86786c6d0cc794d58d38b4824)
